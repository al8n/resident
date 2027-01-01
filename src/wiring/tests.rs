use core::{
  future::{Future, poll_fn, ready},
  num::NonZeroU32,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  io,
  sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
};

use agnostic_lite::tokio::TokioRuntime;
use fairlane::Lane as _;

use super::{
  AsyncGate, ControlledDownstream, EventLog, FnBuild, FnWork, HANG_GUARD, OpenAsyncOnDrop,
  OpenOnDrop, OpenSyncOnDrop, SyncGate, advance_secs, answer_build, async_answer_build, lock,
  member, nz, resolve_keyed_opts, resolve_opts, resolve_pipelined_opts, send_item, settle,
  shutdown_after, team_opts, wait_until, wait_until_async,
};
use crate::{
  AboveCeiling, Activity, AsyncBuild, AsyncPipelined, AsyncTail, AsyncTurn, AsyncWork, Build,
  BuildFailure, CallbackKind, Calls, Claim, Deadline, DeathCause, Displacement, Downstream,
  DownstreamClosed, EmitError, Event, Fate, Fault, Generation, Grace, LaunchFailure, Limit,
  LossKind, Member, MemberIndex, MemberState, Outcome, OutcomeKind, Parent, Parts, Phase,
  Pipelined, Priority, Refused, Reply, RequestError, Requests, RetirementCause, Service, Shutdown,
  ShutdownReport, Stopping, Tail, Team, TeamOptions, Tier, TryRefused, Turn, Unanswered, Unbuilt,
  Width, Work,
  after::{One, Spent},
  driver::{Guard, Letting},
  fixtures::{Below, Edge, Entry, Item, KINDS, LABEL, Log, Ticket, timers, timers::FaultyTimers},
  keyed,
  keyed::{Address, Members, Movable, Partitioner, Pinned, Placer, Pull},
  member::Mark,
  pipelined, pooled,
  stepper::Stepper,
};

fn assert_send<T: Send>(_value: &T) {}

#[test]
fn public_futures_are_send() {
  type AsyncTaskArgs = crate::member::TaskArgs<
    super::AsyncAnswerBuild,
    crate::intake::PooledIntake<
      Item,
      Ticket,
      Priority,
      crate::policy::TeamPolicy<crate::pooled::Band<Priority>>,
    >,
    Edge<(u64, u64)>,
  >;

  #[derive(Clone, Copy)]
  struct SendSvc;

  impl Service for SendSvc {
    type Request = u64;
    type Response = u64;
    type Error = &'static str;
    type Fault = &'static str;
    type Lane = Priority;
  }

  impl Calls<SendSvc> for super::AsyncAnswerWork {}

  struct PipelinedSendWork;

  impl Pipelined for PipelinedSendWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      Ok(item.id)
    }

    fn advance(
      &mut self,
      _stream: &mut (),
      prepared: Result<u64, &'static str>,
      turn: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let _ = turn.answer(prepared.unwrap_or(turn.item().id));
      Ok(())
    }
  }

  struct PipelinedSendBuild;

  impl Build for PipelinedSendBuild {
    type State = PipelinedSendWork;
    type Error = &'static str;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(PipelinedSendWork)
    }
  }

  struct AsyncPipelinedSendWork;

  impl Calls<SendSvc> for AsyncPipelinedSendWork {}

  impl AsyncPipelined for AsyncPipelinedSendWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    fn prepare(
      &mut self,
      item: &Self::Item,
    ) -> impl Future<Output = Result<Self::Prepared, Fault<Self::Fault>>> + Send {
      ready(Ok(item.id))
    }

    fn advance(
      &mut self,
      _stream: &mut (),
      prepared: Result<u64, &'static str>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
      let _ = turn.answer(prepared.unwrap_or(turn.item().id));
      ready(Ok(()))
    }
  }

  struct AsyncPipelinedSendBuild;

  impl AsyncBuild for AsyncPipelinedSendBuild {
    type State = AsyncPipelinedSendWork;
    type Error = &'static str;

    fn build(
      &self,
      _: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(AsyncPipelinedSendWork))
    }
  }

  #[expect(
    clippy::too_many_arguments,
    reason = "compile-time Send proof takes one fixture per public launch shape"
  )]
  fn check_launch(
    options: pooled::Resolved<Priority>,
    keyed_options: keyed::Resolved<Priority>,
    pipelined_options: pipelined::Resolved<Priority>,
    parts: Parts<super::AnswerBuild, Edge<(u64, u64)>, EventLog>,
    keyed_parts: Parts<super::AnswerBuild, Edge<(u64, u64)>, EventLog>,
    pipelined_parts: Parts<PipelinedSendBuild, Edge<(u64, u64)>, EventLog>,
    async_parts: Parts<super::AsyncAnswerBuild, Edge<(u64, u64)>, EventLog>,
    keyed_async_parts: Parts<super::AsyncAnswerBuild, Edge<(u64, u64)>, EventLog>,
    keyed_pinned_async_parts: Parts<super::AsyncAnswerBuild, Edge<(u64, u64)>, EventLog>,
    pipelined_async_parts: Parts<AsyncPipelinedSendBuild, Edge<(u64, u64)>, EventLog>,
    pipelined_pinned_async_parts: Parts<AsyncPipelinedSendBuild, Edge<(u64, u64)>, EventLog>,
    task_args: AsyncTaskArgs,
  ) {
    let launch = pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, options.clone(), parts);
    assert_send(&launch);
    let keyed_launch = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      keyed_options.clone(),
      Partitioner::new(),
      keyed_parts,
    );
    assert_send(&keyed_launch);
    let pipelined_launch = pipelined::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      pipelined_options.clone(),
      Partitioner::new(),
      pipelined_parts,
    );
    assert_send(&pipelined_launch);
    let task_launch = pooled::tasks::<_, _, Ticket, _, _, _>(TokioRuntime, options, async_parts);
    assert_send(&task_launch);
    let keyed_task_launch = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      keyed_options.clone(),
      Partitioner::new(),
      keyed_async_parts,
    );
    assert_send(&keyed_task_launch);
    let keyed_pinned_task_launch = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Pinned, Pull>(
      TokioRuntime,
      keyed_options,
      Partitioner::new().pinned(),
      keyed_pinned_async_parts,
    );
    assert_send(&keyed_pinned_task_launch);
    let pipelined_task_launch = pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      pipelined_options.clone(),
      Partitioner::new(),
      pipelined_async_parts,
    );
    assert_send(&pipelined_task_launch);
    let pipelined_pinned_task_launch =
      pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Pinned, Pull>(
        TokioRuntime,
        pipelined_options,
        Partitioner::new().pinned(),
        pipelined_pinned_async_parts,
      );
    assert_send(&pipelined_pinned_task_launch);
    let member =
      crate::member::task_loop::<TokioRuntime, _, crate::body::Works<_>, _, _>(task_args);
    assert_send(&member);
  }

  fn check_doors(
    producer: pooled::Producer<Item, Ticket, Priority>,
    keyed_producer: keyed::Producer<u64, u64, Item, Ticket, Priority, Pull>,
    requests: Requests<u64, u64, &'static str, &'static str, Priority>,
    team: Team,
    turn: &mut AsyncTurn<'_, super::AsyncAnswerWork>,
    pipelined_turn: &mut pipelined::AsyncTurn<'_, AsyncPipelinedSendWork>,
    tail: &mut AsyncTail<'_, (u64, u64)>,
  ) {
    let reserve = producer.reserve(Priority::Batch);
    assert_send(&reserve);
    let owned = producer.reserve_owned(Priority::Batch);
    assert_send(&owned);
    let addr = Address::new(1_u64);
    let keyed_reserve = keyed_producer.reserve(&addr, Priority::Batch);
    assert_send(&keyed_reserve);
    let keyed_owned = keyed_producer.reserve_owned(&addr, Priority::Batch);
    assert_send(&keyed_owned);
    let call = requests.call(Priority::Batch, 1);
    assert_send(&call);
    let stop = team.shutdown(Shutdown::Graceful(Deadline::unlimited()));
    assert_send(&stop);
    assert_send(&turn.stopping());
    let emit = turn.emit(0, (0, 0));
    assert_send(&emit);
    drop(emit);
    let req = turn.request(SendSvc, Priority::Batch, 1);
    assert_send(&req);
    assert_send(&pipelined_turn.stopping());
    let p_emit = pipelined_turn.emit((0, 0));
    assert_send(&p_emit);
    drop(p_emit);
    let p_req = pipelined_turn.request(SendSvc, Priority::Batch, 1);
    assert_send(&p_req);
    let stopping = tail.stopping();
    assert_send(&stopping);
    let emit = tail.emit((0, 0));
    assert_send(&emit);
  }

  const _: () = {
    let _ = check_launch;
    let _ = check_doors;
  };
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_thread_is_started_named_and_enlisted() {
  let stepper = Stepper::install(1);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let names = Arc::new(Mutex::new(Vec::<(Member, Option<String>)>::new()));
  let m0_gate = stepper.gate();
  let mut m0_guard = OpenOnDrop::new(m0_gate.clone());

  let names_build = Arc::clone(&names);
  let build = FnBuild::new(move |who: Member| {
    let thread_name = std::thread::current().name().map(str::to_owned);
    lock(&names_build).push((who, thread_name));
    let gate = m0_gate.clone();
    Ok(FnWork::new(move |turn| {
      if who.index() == MemberIndex::new(0) {
        gate.wait();
      }
      for (at, item) in turn.items().iter().enumerate() {
        turn.emit(at, (item.id, 0)).expect("emit succeeds");
        turn.answer(at, item.id).expect("answer succeeds");
      }
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let recorded = lock(&names).clone();
  assert_eq!(recorded.len(), 2);
  assert!(recorded.contains(&(member(0, 0), Some(format!("{LABEL}/0")))));
  assert!(recorded.contains(&(member(1, 0), Some(format!("{LABEL}/1")))));

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  m0_guard.open();
  settle().await;

  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));

  let events = observer.events();
  assert!(matches!(events.first(), Some(Event::Watched(_))));
  assert_eq!(observer.built().len(), 2);

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
  assert!(observer.has_stopped());
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_build_that_says_no_is_reported() {
  let stepper = Stepper::install(2);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let build = FnBuild::new(|who: Member| match who.generation().get() {
    0 => Ok(FnWork::<(u64, u64)>::new(|_turn| {
      Err(Fault::Fatal("lose state"))
    })),
    1 => Err(Unbuilt::Later("transient build refusal")),
    _ => Err(Unbuilt::Never("permanent build refusal")),
  });

  let team = team_opts(1, Limit::Unlimited, Limit::Unlimited)
    .with_backoff(Duration::from_secs(1))
    .with_restart_limit(5);
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  // Gen 0 declared loss -> immediate rebuild gen 1 (`Later`) -> backoff 1s -> gen 2 (`Never`) ->
  // retires member 0 and kills the team.
  advance_secs(3).await;

  let death = observer
    .died()
    .expect("team died after sole member retired");
  assert!(matches!(death.cause(), DeathCause::Retired(_)));
  assert_eq!(s1.outcome(), Some(Err(Unanswered::Stranded(death))));
  let losses = observer.losses();
  assert!(losses.iter().any(|r| r.loss().kind() == LossKind::Declared));
  assert!(losses.iter().any(|r| {
    r.loss().kind() == LossKind::Unbuilt && r.loss().reason().as_str() == "transient build refusal"
  }));
  let retired = observer.retired();
  assert_eq!(retired.len(), 1);
  assert_eq!(
    retired[0].cause(),
    &RetirementCause::Never("permanent build refusal".into())
  );

  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
  assert!(observer.has_stopped());
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_loss_is_reported_after_its_claims() {
  let stepper = Stepper::install(3);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let build = FnBuild::new(|_| {
    Ok(FnWork::<(u64, u64)>::new(|_turn| {
      panic!("body panic for ordering check");
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let (ticket, stub) = Ticket::new(1, &log);
  let outcome_at_lost = Arc::new(Mutex::new(None));
  let stub_for_hook = Arc::clone(&stub);
  let out_for_hook = Arc::clone(&outcome_at_lost);
  observer.on_event(move |event| {
    if matches!(event, Event::Lost(_)) {
      *lock(&out_for_hook) = Some(stub_for_hook.outcome());
    }
  });

  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve")
    .send(Item::new(1), ticket)
    .expect("send");
  settle().await;

  let seen = lock(&outcome_at_lost)
    .clone()
    .expect("Event::Lost was observed");
  assert!(
    matches!(seen, Some(Err(Unanswered::Blamed(_)))),
    "claim must already be settled when Event::Lost is delivered, got {seen:?}"
  );

  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_timer_is_fired_at_its_moment_or_later() {
  let stepper = Stepper::install(4);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let stall_gate = stepper.gate();
  let mut stall_guard = OpenOnDrop::new(stall_gate.clone());

  let build = FnBuild::new(move |who: Member| {
    let gate = stall_gate.clone();
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      if who.generation().get() < 2 {
        let _ = turn.answer(0, turn.items()[0].id);
        return Err(Fault::Fatal("trigger backoff"));
      }
      gate.wait();
      Ok(())
    }))
  });

  let team = team_opts(1, Limit::After(Duration::from_secs(5)), Limit::Unlimited)
    .with_backoff(Duration::from_secs(2))
    .with_stall_notice(Some(Duration::from_secs(3)))
    .with_restart_limit(5);
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  // Loss #1 rebuilds immediately; loss #2 arms backoff for 2s.
  let _ = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let _ = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  let loss2_at = observer
    .timed()
    .into_iter()
    .filter(|(_, e)| matches!(e, Event::Lost(_)))
    .nth(1)
    .expect("second loss recorded")
    .0;

  advance_secs(3).await;
  let gen2_built_at = observer
    .timed()
    .into_iter()
    .find_map(|(t, e)| match e {
      Event::Built(b) if b.member() == member(0, 2) => Some(t),
      _ => None,
    })
    .expect("generation 2 built after backoff");
  assert!(
    gen2_built_at >= loss2_at + Duration::from_secs(2),
    "rebuild fired early: built at {gen2_built_at:?}, loss2 at {loss2_at:?}"
  );

  // Item 3 stalls at the gate: notice at >= 3s, OutOfService at >= 5s.
  let call_start = Duration::from_nanos(fairlane::Clock::now(&stepper.clock()).as_nanos());
  let _ = send_item(&producer, Priority::Batch, 3, &log).await;
  settle().await;
  advance_secs(7).await;

  let slow_at = observer
    .timed()
    .into_iter()
    .find_map(|(t, e)| matches!(e, Event::Slow(_)).then_some(t))
    .expect("stall notice fired");
  let oos_at = observer
    .timed()
    .into_iter()
    .find_map(|(t, e)| matches!(e, Event::OutOfService(_)).then_some(t))
    .expect("out of service fired");
  assert!(slow_at >= call_start + Duration::from_secs(3));
  assert!(oos_at >= call_start + Duration::from_secs(5));

  stall_guard.open();
  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_sweep_settles_what_is_queued() {
  let stepper = Stepper::install(5);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let calls = Arc::new(AtomicUsize::new(0));

  let calls_b = Arc::clone(&calls);
  let build = FnBuild::new(move |_| {
    let calls = Arc::clone(&calls_b);
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      calls.fetch_add(1, Ordering::SeqCst);
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  stepper.hold(member(0, 0));
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  let s3 = send_item(&producer, Priority::Batch, 3, &log).await;

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(2)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(1).await;
  stepper.let_run(member(0, 0));
  advance_secs(2).await;
  let report = stop.await;

  assert_eq!(report.detached(), 0);
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  for stub in [&s1, &s2, &s3] {
    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );
  }
  for id in 1..=3u64 {
    assert!(
      below.marks().iter().any(|(m, f)| {
        f.origin == id && *m == Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped))
      }),
      "item {id} must receive Settled(GivenUp(Stopped))"
    );
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_stop_signal_ends_a_wait() {
  let stepper = Stepper::install(6);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(answer_build(), below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  // Keep producer alive so the abort stop signal alone ends the idle receive wait.
  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(10)))));
  let first = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  assert!(first.is_pending());
  advance_secs(1).await;
  let second = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  let Poll::Ready(report) = second else {
    panic!("idle member must exit on abort signal without waiting for 10s grace");
  };
  assert_eq!(report.detached(), 0);
  drop(producer);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_thread_is_left_behind_at_the_grace() {
  let stepper = Stepper::install(7);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());

  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    Ok(FnWork::<(u64, u64)>::new(move |_turn| {
      gate.wait();
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(s1.outcome(), None);

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(2)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  // 1s for sample to read stop and arm 2s grace; 2s for grace to expire.
  advance_secs(3).await;
  let report = stop.await;

  assert_eq!(report.detached(), 1);
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  gate_guard.open();
  settle().await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_label_with_a_nul_starts_no_thread() {
  let stepper = Stepper::install(8);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let builds = Arc::new(AtomicUsize::new(0));

  let builds_b = Arc::clone(&builds);
  let build = FnBuild::new(move |_| {
    builds_b.fetch_add(1, Ordering::SeqCst);
    Ok(FnWork::<(u64, u64)>::new(|_turn| Ok(())))
  });

  let team = TeamOptions::new(
    "a\0b",
    Width::Fixed(nz(1)),
    Limit::Unlimited,
    Limit::Unlimited,
  );
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);

  let Err(unstaffed) =
    pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts).await
  else {
    panic!("label containing NUL must refuse launch");
  };
  let LaunchFailure::Member(failure) = unstaffed.cause() else {
    panic!(
      "expected LaunchFailure::Member, got {:?}",
      unstaffed.cause()
    );
  };
  assert_eq!(failure.member(), MemberIndex::new(0));
  let BuildFailure::Thread(error) = failure.cause() else {
    panic!("expected BuildFailure::Thread, got {:?}", failure.cause());
  };
  assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
  assert_eq!(builds.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn the_launch_names_the_lowest_member_whose_build_failed() {
  let stepper = Stepper::install(9);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let dropped_built = Arc::new(AtomicUsize::new(0));

  let dropped_b = Arc::clone(&dropped_built);
  let build = FnBuild::with_error(move |who: Member| match who.index().get() {
    1 => Err(Unbuilt::Never(101u32)),
    3 => Err(Unbuilt::Never(303u32)),
    _ => {
      let dropped = Arc::clone(&dropped_b);
      Ok(
        FnWork::<(u64, u64)>::new(|_turn| Ok(())).with_drop(move || {
          dropped.fetch_add(1, Ordering::SeqCst);
        }),
      )
    }
  });

  let resolved = resolve_opts(team_opts(4, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);

  let Err(unstaffed) =
    pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts).await
  else {
    panic!("launch with failing members 1 and 3 must fail");
  };
  let LaunchFailure::Member(failure) = unstaffed.cause() else {
    panic!("expected Member failure, got {:?}", unstaffed.cause());
  };
  assert_eq!(failure.member(), MemberIndex::new(1));
  assert!(
    matches!(failure.cause(), BuildFailure::Refused(101)),
    "expected member 1's own error 101, got {:?}",
    failure.cause()
  );
  advance_secs(2).await;
  assert!(observer.has_stopped());
  assert_eq!(
    dropped_built.load(Ordering::SeqCst),
    2,
    "built members 0 and 2 must be signalled and exit"
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_constructor_that_is_dropped_stops_its_launch() {
  let stepper = Stepper::install(10);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let m1_gate = stepper.gate();
  let mut m1_guard = OpenOnDrop::new(m1_gate.clone());
  let m0_dropped = Arc::new(AtomicUsize::new(0));
  let m1_entered = Arc::new(AtomicBool::new(false));

  let m0_dropped_b = Arc::clone(&m0_dropped);
  let m1_entered_b = Arc::clone(&m1_entered);
  let build = FnBuild::new(move |who: Member| {
    if who.index() == MemberIndex::new(1) {
      m1_entered_b.store(true, Ordering::SeqCst);
      m1_gate.wait();
    }
    let dropped = Arc::clone(&m0_dropped_b);
    Ok(
      FnWork::<(u64, u64)>::new(|_turn| Ok(())).with_drop(move || {
        if who.index() == MemberIndex::new(0) {
          dropped.fetch_add(1, Ordering::SeqCst);
        }
      }),
    )
  });

  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);

  {
    let mut launch = Box::pin(pooled::threads::<_, _, Ticket, _, _, _>(
      TokioRuntime,
      resolved,
      parts,
    ));
    let first = poll_fn(|cx| Poll::Ready(launch.as_mut().poll(cx))).await;
    assert!(first.is_pending());
    settle().await;
    assert!(m1_entered.load(Ordering::SeqCst));
    // Dropping `launch` arms LaunchGuard -> aborting stop with no grace.
    drop(launch);
  }

  advance_secs(2).await;
  assert!(observer.has_stopped());
  m1_guard.open();
  settle().await;
  assert_eq!(m0_dropped.load(Ordering::SeqCst), 1);
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_launch_whose_supervisor_is_dropped_is_refused() {
  let rt = tokio::runtime::Builder::new_current_thread()
    .enable_time()
    .start_paused(true)
    .build()
    .expect("build test runtime");
  let stepper = Stepper::spawn_on(rt.handle(), 11);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let m1_gate = stepper.gate();
  let mut m1_guard = OpenOnDrop::new(m1_gate.clone());
  let m0_built = Arc::new(AtomicBool::new(false));
  let m1_entered = Arc::new(AtomicBool::new(false));

  let m0_built_b = Arc::clone(&m0_built);
  let m1_entered_b = Arc::clone(&m1_entered);
  let build = FnBuild::new(move |who: Member| {
    if who.index() == MemberIndex::new(0) {
      m0_built_b.store(true, Ordering::SeqCst);
    } else {
      m1_entered_b.store(true, Ordering::SeqCst);
      m1_gate.wait();
    }
    Ok(FnWork::<(u64, u64)>::new(|_turn| Ok(())))
  });

  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);

  let mut launch = Box::pin(pooled::threads::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    resolved,
    parts,
  ));
  rt.block_on(async {
    let first = poll_fn(|cx| Poll::Ready(launch.as_mut().poll(cx))).await;
    assert!(first.is_pending());
    settle().await;
    assert!(m0_built.load(Ordering::SeqCst));
    assert!(m1_entered.load(Ordering::SeqCst));
  });

  // Dropping the runtime drops the supervisor task while member 1 is still at its build gate.
  drop(rt);

  let mut cx = Context::from_waker(Waker::noop());
  let polled = launch.as_mut().poll(&mut cx);
  let Poll::Ready(Err(unstaffed)) = polled else {
    panic!("dropped supervisor must refuse launch immediately, got pending or Ok");
  };
  let LaunchFailure::Member(failure) = unstaffed.cause() else {
    panic!("expected Member failure, got {:?}", unstaffed.cause());
  };
  assert_eq!(failure.member(), MemberIndex::new(1));
  let BuildFailure::Thread(error) = failure.cause() else {
    panic!("expected BuildFailure::Thread, got {:?}", failure.cause());
  };
  assert_eq!(error.kind(), io::ErrorKind::Other);

  m1_guard.open();
  drop(stepper);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn p25_a_spin_on_a_closed_downstream_is_stalled() {
  let stepper = Stepper::install(12);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let g1 = stepper.gate();
  let g2 = stepper.gate();
  let g3 = stepper.gate();
  let g4 = stepper.gate();
  let mut guard1 = OpenOnDrop::new(g1.clone());
  let mut guard2 = OpenOnDrop::new(g2.clone());
  let mut guard3 = OpenOnDrop::new(g3.clone());
  let mut guard4 = OpenOnDrop::new(g4.clone());
  let replies = Arc::new(Mutex::new(Vec::<&'static str>::new()));

  let replies_b = Arc::clone(&replies);
  let build = FnBuild::new(move |_| {
    let g1 = g1.clone();
    let g2 = g2.clone();
    let g3 = g3.clone();
    let g4 = g4.clone();
    let replies = Arc::clone(&replies_b);
    Ok(FnWork::new(move |turn| {
      let id = turn.items()[0].id;
      let r0 = match turn.emit(0, (id, 0)) {
        Err(EmitError::Closed(_)) => "closed",
        _ => "other",
      };
      lock(&replies).push(r0);
      g1.wait();
      for (seq, gate) in [(1u64, &g2), (2, &g3), (3, &g4)] {
        let r = match turn.emit(0, (id, seq)) {
          Err(EmitError::GivenUp(_)) => "given_up",
          _ => "other",
        };
        lock(&replies).push(r);
        gate.wait();
      }
      Ok(())
    }))
  });

  let team = team_opts(1, Limit::After(Duration::from_secs(3)), Limit::Unlimited);
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  below.close();
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  // At t=0 `emit(0)` saw Closed and wrote the heartbeat once. Each subsequent `GivenUp` retry at
  // t=1s, t=2s, t=3s must NOT advance the heartbeat count, so silence reaches stall_timeout=3s by
  // t=4s.
  advance_secs(1).await;
  guard1.open();
  settle().await;

  advance_secs(1).await;
  guard2.open();
  settle().await;

  advance_secs(1).await;
  guard3.open();
  settle().await;

  advance_secs(1).await;
  assert_eq!(
    *lock(&replies),
    ["closed", "given_up", "given_up", "given_up"]
  );
  assert!(
    !observer.out_of_service().is_empty(),
    "spinning on refused emit must not reset silence; member must go OutOfService at stall timeout"
  );
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );

  guard4.open();
  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_woken_waiter_that_never_runs_is_passed_over() {
  let stepper = Stepper::install(13);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let setup_gate = stepper.gate();
  let mut setup_guard = OpenOnDrop::new(setup_gate.clone());
  let busy_members = Arc::new(Mutex::new(Vec::<Member>::new()));

  let busy_b = Arc::clone(&busy_members);
  let build = FnBuild::new(move |who: Member| {
    let gate = setup_gate.clone();
    let busy = Arc::clone(&busy_b);
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let items = turn.items();
      if items[0].id >= 100 {
        lock(&busy).push(who);
        gate.wait();
      }
      for (at, item) in items.iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let team = team_opts(3, Limit::After(Duration::from_secs(5)), Limit::Unlimited);
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  // Occupy two members with gated setup items so the remaining member is guaranteed to be the sole
  // waiter at the front of the receive queue; then hold it and release the other two behind it.
  let s101 = send_item(&producer, Priority::Batch, 101, &log).await;
  let s102 = send_item(&producer, Priority::Batch, 102, &log).await;
  settle().await;
  let blocked = lock(&busy_members).clone();
  assert_eq!(
    blocked.len(),
    2,
    "two setup items occupy two distinct members"
  );
  let held = [member(0, 0), member(1, 0), member(2, 0)]
    .into_iter()
    .find(|m| !blocked.contains(m))
    .expect("one idle member remains at head of receive line");

  stepper.hold(held);
  setup_guard.open();
  settle().await;
  assert_eq!(s101.outcome(), Some(Ok(101)));
  assert_eq!(s102.outcome(), Some(Ok(102)));

  // Item 1 wakes `held` (first in line); while held it does not run, and within two sample periods
  // PassOn hands item 1 to one of the other two members.
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(
    s1.outcome(),
    None,
    "woken held waiter must hold the notification until PassOn"
  );
  advance_secs(2).await;
  assert_eq!(
    s1.outcome(),
    Some(Ok(1)),
    "held woken waiter must be passed over within two sample periods"
  );

  // `held` stays held past its stall timeout (5s) and is fenced Starved when it returns.
  advance_secs(5).await;
  assert!(observer.out_of_service().iter().any(|s| s.member() == held));
  stepper.let_run(held);
  settle().await;
  assert!(
    observer
      .losses()
      .iter()
      .any(|r| r.loss().member() == held && r.loss().kind() == LossKind::Starved)
  );
  assert!(!matches!(s1.outcome(), Some(Err(Unanswered::Blamed(_)))));

  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_waker_that_panics_inside_a_take_costs_no_item() {
  let stepper = Stepper::install(14);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 4, 4, 4);
  let parts = Parts::new(answer_build(), below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  // Let member 0 park its receive wait in ReceiverCell first.
  settle().await;

  stepper.hold(member(0, 0));
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  let s3 = send_item(&producer, Priority::Batch, 3, &log).await;
  let s4 = send_item(&producer, Priority::Batch, 4, &log).await;

  // Lane capacity (4) is now full; park a 5th reserve with a waker that panics when woken.
  let mut waiter = Box::pin(producer.reserve(Priority::Batch));
  let panicking = super::PanickingWaker::waker();
  let mut cx = Context::from_waker(&panicking);
  assert!(waiter.as_mut().poll(&mut cx).is_pending());

  stepper.let_run(member(0, 0));
  settle().await;

  for (id, stub) in [(1, &s1), (2, &s2), (3, &s3), (4, &s4)] {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
  assert!(observer.callback_panics().contains(&CallbackKind::Waker));
  assert!(observer.losses().is_empty());
  assert_eq!(
    team.snapshot().members()[0].generation(),
    Generation::new(0)
  );

  drop(waiter);
  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_flusher_whose_last_flush_panics_still_ends_the_stop() {
  let stepper = Stepper::install(15);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(answer_build(), below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;
  drop(producer);

  below.panic_next_flush();
  let mut stop = pin!(team.shutdown(Shutdown::Graceful(Deadline::unlimited())));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(5).await;

  let resolved_stop = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  let Poll::Ready(report) = resolved_stop else {
    panic!("shutdown must still resolve when the last flush panics");
  };
  assert_eq!(report.detached(), 0);
  assert!(
    observer
      .callback_panics()
      .contains(&CallbackKind::PollFlush)
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_stop_that_ends_a_wait_for_room_hands_the_output_back() {
  struct TrackedOut(Arc<AtomicUsize>);
  impl Drop for TrackedOut {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  let stepper = Stepper::install(16);
  let log = Log::default();
  let below = Below::<TrackedOut>::new(0, &log);
  let observer = EventLog::new();
  let out_drops = Arc::new(AtomicUsize::new(0));
  let body_checked = Arc::new(AtomicBool::new(false));

  let drops_b = Arc::clone(&out_drops);
  let checked_b = Arc::clone(&body_checked);
  let build = FnBuild::new(move |_| {
    let drops = Arc::clone(&drops_b);
    let checked = Arc::clone(&checked_b);
    Ok(FnWork::<TrackedOut>::new(move |turn| {
      let id = turn.items()[0].id;
      let result = turn.emit(0, TrackedOut(Arc::clone(&drops)));
      let Err(EmitError::Stopping(returned)) = result else {
        panic!("expected EmitError::Stopping with output handed back");
      };
      assert_eq!(
        drops.load(Ordering::SeqCst),
        0,
        "output must not be dropped before being handed back to the body"
      );
      drop(returned);
      assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "output must be dropped once, by the body"
      );
      assert_eq!(
        turn
          .answer(0, id)
          .expect_err("already settled")
          .into_inner(),
        id
      );
      checked.store(true, Ordering::SeqCst);
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(s1.outcome(), None);

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(5)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(2).await;
  let report = stop.await;

  assert_eq!(report.detached(), 0);
  assert!(body_checked.load(Ordering::SeqCst));
  assert_eq!(out_drops.load(Ordering::SeqCst), 1);
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_downstream_that_panics_in_emit_gives_its_item_up() {
  // Case 1 (`poll_ready` panics) and Case 2 (`send` panics).
  for (seed, kind) in [
    (17u64, CallbackKind::PollReady),
    (18u64, CallbackKind::Send),
  ] {
    let stepper = Stepper::install(seed);
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let body_checked = Arc::new(AtomicBool::new(false));

    let checked_b = Arc::clone(&body_checked);
    let build = FnBuild::new(move |_| {
      let checked = Arc::clone(&checked_b);
      Ok(FnWork::new(move |turn| {
        let id = turn.items()[0].id;
        let first = turn.emit(0, (id, 0));
        if kind == CallbackKind::Send {
          assert!(first.is_ok(), "expected Ok(()), got {first:?}");
        } else {
          assert!(
            matches!(first, Err(EmitError::GivenUp((o, 0))) if o == id),
            "expected GivenUp(({id}, 0)), got {first:?}"
          );
        }
        assert!(turn.is_given_up(0));
        let second = turn.emit(0, (id, 1));
        assert!(
          matches!(second, Err(EmitError::GivenUp((o, 1))) if o == id),
          "expected GivenUp(({id}, 1)), got {second:?}"
        );
        assert_eq!(
          turn
            .answer(0, id)
            .expect_err("already settled")
            .into_inner(),
          id
        );
        checked.store(true, Ordering::SeqCst);
        Ok(())
      }))
    });

    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
    let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
    let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();

    if kind == CallbackKind::PollReady {
      below.panic_next_ready();
    } else {
      below.panic_next_send();
    }
    let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    settle().await;

    assert!(body_checked.load(Ordering::SeqCst), "{kind:?}");
    assert_eq!(
      s1.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered))),
      "{kind:?}"
    );
    assert!(observer.callback_panics().contains(&kind), "{kind:?}");
    assert!(observer.losses().is_empty(), "{kind:?}");
    assert_eq!(
      team.snapshot().members()[0].generation(),
      Generation::new(0),
      "{kind:?}"
    );

    let stop = pin!(team.shutdown(Shutdown::Graceful(Deadline::unlimited())));
    drop(producer);
    advance_secs(2).await;
    let _ = stop.await;
  }

  // Case 3 (`clone` panics inside `emit`): item 0 leaves a parked readiness wait on `Stopping`,
  // then item 1's first `emit` clones the parked downstream and panics.
  {
    let stepper = Stepper::install(19);
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(0, &log);
    let observer = EventLog::new();
    let body_checked = Arc::new(AtomicBool::new(false));

    let below_b = below.clone();
    let checked_b = Arc::clone(&body_checked);
    let build = FnBuild::new(move |_| {
      let below = below_b.clone();
      let checked = Arc::clone(&checked_b);
      Ok(FnWork::new(move |turn| {
        let items = turn.items();
        assert_eq!(items.len(), 2);
        let id0 = items[0].id;
        let id1 = items[1].id;
        let r0 = turn.emit(0, (id0, 0));
        assert!(
          matches!(r0, Err(EmitError::Stopping((o, 0))) if o == id0),
          "expected Stopping(({id0}, 0)), got {r0:?}"
        );
        below.panic_next_clone();
        let r1 = turn.emit(1, (id1, 0));
        assert!(
          matches!(r1, Err(EmitError::GivenUp((o, 0))) if o == id1),
          "expected GivenUp(({id1}, 0)), got {r1:?}"
        );
        assert!(turn.is_given_up(1));
        let r1_again = turn.emit(1, (id1, 1));
        assert!(
          matches!(r1_again, Err(EmitError::GivenUp((o, 1))) if o == id1),
          "expected GivenUp(({id1}, 1)), got {r1_again:?}"
        );
        assert_eq!(
          turn
            .answer(1, id1)
            .expect_err("already settled")
            .into_inner(),
          id1
        );
        checked.store(true, Ordering::SeqCst);
        Ok(())
      }))
    });

    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 2, 2, 8);
    let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
    let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;

    stepper.hold(member(0, 0));
    let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    stepper.let_run(member(0, 0));
    settle().await;

    let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(10)))));
    let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
    advance_secs(2).await;
    let report = stop.await;

    assert_eq!(report.detached(), 0);
    assert!(body_checked.load(Ordering::SeqCst));
    assert_eq!(
      s1.outcome(),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );
    assert_eq!(
      s2.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
    assert!(observer.callback_panics().contains(&CallbackKind::Clone));
    assert!(observer.losses().is_empty());
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_downstream_that_cannot_be_cloned_costs_a_rebuild() {
  let stepper = Stepper::install(20);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let lifecycle = Arc::new(Mutex::new(Vec::<(Member, &'static str)>::new()));
  let served_by = Arc::new(Mutex::new(Vec::<Member>::new()));

  let lc_b = Arc::clone(&lifecycle);
  let served_b = Arc::clone(&served_by);
  let build = FnBuild::new(move |who: Member| {
    lock(&lc_b).push((who, "built"));
    let lc_drop = Arc::clone(&lc_b);
    let served = Arc::clone(&served_b);
    Ok(
      FnWork::<(u64, u64)>::new(move |turn| {
        lock(&served).push(who);
        for (at, item) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      })
      .with_drop(move || {
        lock(&lc_drop).push((who, "dropped"));
      }),
    )
  });

  // Clone #1 is flusher's first clone, #2 is member 0's enlistment, #3 is member 1's first
  // enlistment (panics once).
  let downstream = ControlledDownstream::panic_on_clone(below.edge(), 3);
  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, downstream, observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  // Wait for member 1's failed enlistment -> crash -> immediate rebuild to generation 1.
  advance_secs(2).await;

  assert!(observer.callback_panics().contains(&CallbackKind::Clone));
  let losses = observer.losses();
  assert_eq!(losses.len(), 1);
  assert_eq!(losses[0].loss().member(), member(1, 0));
  assert_eq!(losses[0].loss().kind(), LossKind::Crashed);
  assert_eq!(losses[0].loss().in_hand(), 0);

  // Member 1's first state was dropped before its second generation was built.
  let steps = lock(&lifecycle).clone();
  let dropped_0 = steps
    .iter()
    .position(|&(m, kind)| m == member(1, 0) && kind == "dropped")
    .expect("member 1 gen 0 dropped");
  let built_1 = steps
    .iter()
    .position(|&(m, kind)| m == member(1, 1) && kind == "built")
    .expect("member 1 gen 1 built");
  assert!(
    dropped_0 < built_1,
    "gen 0 state must drop before gen 1 builds: {steps:?}"
  );

  // Hold member 0 so member 1 (generation 1) serves the item once PassOn wakes it.
  stepper.hold(member(0, 0));
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  advance_secs(2).await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert!(lock(&served_by).contains(&member(1, 1)));

  stepper.let_run(member(0, 0));
  drop(producer);
  let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn two_stops_in_one_sample_period_abort() {
  let stepper = Stepper::install(21);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(answer_build(), below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  stepper.hold(member(0, 0));
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;

  // Raise Abort first, then drop the last producer (raising Graceful) BEFORE one sample period:
  // merge must keep Abort rather than letting Graceful overwrite it.
  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(2)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  drop(producer);

  advance_secs(1).await;
  stepper.let_run(member(0, 0));
  advance_secs(2).await;
  let report = stop.await;
  assert_eq!(report.detached(), 0);
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting))),
    "abort must win over graceful raised in the same sample period"
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn the_end_of_input_stops_a_team_gracefully() {
  let stepper = Stepper::install(22);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(answer_build(), below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  drop(producer);
  advance_secs(2).await;

  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert!(observer.has_stopped());
  assert_eq!(team.snapshot().phase(), Phase::Stopped);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_graceful_stop_becomes_an_abort_at_its_deadline() {
  let stepper = Stepper::install(23);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());

  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let items = turn.items();
      if items[0].id == 1 {
        gate.wait();
      }
      for (at, item) in items.iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;

  let mut stop = pin!(team.shutdown(Shutdown::Graceful(Deadline::after(Duration::from_secs(2)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  // After 1s: graceful stop read, refusing new items, item 2 still queued until deadline.
  advance_secs(1).await;
  assert!(matches!(
    producer.try_reserve(Priority::Batch),
    Err(TryRefused::Refused(Refused::Stopped(Stopping::Graceful)))
  ));
  assert_eq!(s2.outcome(), None);

  // After 2s more: deadline fires -> abort with no grace, sweeping item 2 and reclaiming item 1.
  advance_secs(2).await;
  let report = stop.await;
  assert_eq!(report.detached(), 1);
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  assert_eq!(
    s2.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  gate_guard.open();
  settle().await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_deadlines_grace_lets_a_turn_return() {
  let stepper = Stepper::install(23);
  let log = Log::default();
  // No room below: the body waits in its emit, until the stop ends the wait.
  let below = Below::<(u64, u64)>::new(0, &log);
  let observer = EventLog::new();
  let handed_back = Arc::new(AtomicBool::new(false));

  let handed_back_b = Arc::clone(&handed_back);
  let build = FnBuild::new(move |_| {
    let handed_back = Arc::clone(&handed_back_b);
    Ok(FnWork::new(move |turn| {
      let id = turn.items()[0].id;
      let sent = turn.emit(0, (id, 0));
      handed_back.store(
        matches!(sent, Err(EmitError::Stopping(_))),
        Ordering::SeqCst,
      );
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;

  let deadline =
    Deadline::after(Duration::from_secs(2)).with_grace(Grace::after(Duration::from_secs(60)));
  let mut stop = pin!(team.shutdown(Shutdown::Graceful(deadline)));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  // Read at the sample of 1 s: the deadline is at 3 s.
  advance_secs(2).await;
  assert_eq!(s1.outcome(), None, "the graceful stop waits for its turn");

  advance_secs(2).await;
  let stopped = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  let Poll::Ready(report) = stopped else {
    panic!("the stop ends once its turn has returned, long before its grace is over");
  };
  assert_eq!(report.detached(), 0);
  assert!(handed_back.load(Ordering::SeqCst));
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
}

/// What the node below was told and took of one item that was answered, and of the tail that its
/// member's hook sent: the output, the item's `settled`, and then the tail.
fn is_finished_behind_its_item(log: &Log) -> bool {
  let below: Vec<_> = log
    .entries()
    .into_iter()
    .filter_map(|entry| match entry {
      Entry::Sent(_) => Some("sent"),
      Entry::Mark(Mark::Settled(Fate::Whole), _) => Some("settled"),
      Entry::Tail(_) => Some("tail"),
      _ => None,
    })
    .collect();
  below == ["sent", "settled", "tail"]
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_graceful_stop_finishes_the_member_that_worked() {
  /// It sends an output for each item, and one more for the last as its team stops.
  struct HoldsBack(u64);
  impl crate::Work for HoldsBack {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut crate::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      self.0 = turn.items()[0].id;
      let _ = turn.emit(0, (self.0, 0));
      let _ = turn.answer(0, self.0);
      Ok(())
    }

    fn finish(&mut self, _stream: &mut (), tail: &mut Tail<'_, Self::Output>) {
      let _ = tail.emit((self.0, 1));
    }
  }
  struct HoldsBackBuild;
  impl crate::Build for HoldsBackBuild {
    type State = HoldsBack;
    type Error = &'static str;

    fn build(&self, _who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(HoldsBack(0))
    }
  }

  let stepper = Stepper::install(29);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(HoldsBackBuild, below.edge(), EventLog::new()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));

  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  // Two members, of which one worked.
  assert_eq!((report.finished(), report.detached()), (1, 0));
  assert!(is_finished_behind_its_item(&log), "{:?}", log.entries());
  let sent: Vec<_> = below.sent().into_iter().map(|(_, output)| output).collect();
  assert_eq!(sent, [(1, 0), (1, 1)]);
}

/// The report counts one item answered, one of a call that failed, and one that was withdrawn, and
/// none of any other outcome.
fn counts_one_of_each(report: &ShutdownReport) {
  for kind in KINDS {
    let one = matches!(
      kind,
      OutcomeKind::Answered | OutcomeKind::Faulted | OutcomeKind::Withdrawn
    );
    assert_eq!(report.count(kind), usize::from(one), "{kind:?}");
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_stops_report_counts_each_outcome() {
  let stepper = Stepper::install(40);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build = FnBuild::new(move |_| {
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let id = turn.items()[0].id;
      if id == 2 {
        return Err(Fault::Recoverable("the call fails, and its state is kept"));
      }
      let _ = turn.answer(0, id);
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  stepper.hold(member(0, 0));
  let answered = send_item(&producer, Priority::Batch, 1, &log).await;
  let faulted = send_item(&producer, Priority::Batch, 2, &log).await;
  let withdrawn = send_item(&producer, Priority::Batch, 3, &log).await;
  withdrawn.let_go();
  stepper.let_run(member(0, 0));
  settle().await;

  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(answered.outcome(), Some(Ok(1)));
  assert!(matches!(
    faulted.outcome(),
    Some(Err(Unanswered::Faulted(_)))
  ));
  assert_eq!(withdrawn.outcome(), Some(Err(Unanswered::Withdrawn)));
  counts_one_of_each(&report);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_dropped_team_is_detached() {
  let stepper = Stepper::install(24);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(answer_build(), below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  drop(team);
  advance_secs(2).await;
  assert!(!observer.has_stopped());

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert!(!observer.has_stopped());

  drop(producer);
  advance_secs(2).await;
  assert!(observer.has_stopped());
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_live_batch_cap_is_read_at_the_next_take() {
  let stepper = Stepper::install(25);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let observer = EventLog::new();
  let first_turn_gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(first_turn_gate.clone());
  let batch_sizes = Arc::new(Mutex::new(Vec::<usize>::new()));

  let sizes_b = Arc::clone(&batch_sizes);
  let build = FnBuild::new(move |_| {
    let gate = first_turn_gate.clone();
    let sizes = Arc::clone(&sizes_b);
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let items = turn.items();
      let turn_num = {
        let mut sizes = lock(&sizes);
        sizes.push(items.len());
        sizes.len()
      };
      if turn_num == 1 {
        gate.wait();
      }
      for (at, item) in items.iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 4, 4, 16);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  // Queue 8 items while member 0 is held, then let member 0 take its first batch of 4.
  stepper.hold(member(0, 0));
  let mut stubs = Vec::new();
  for id in 1..=8u64 {
    stubs.push(send_item(&producer, Priority::Batch, id, &log).await);
  }
  stepper.let_run(member(0, 0));
  settle().await;
  assert_eq!(*lock(&batch_sizes), [4]);

  // Lower live batch cap to 1 while turn 1 is still in hand.
  producer
    .live()
    .set_batch(Priority::Batch, nz(1))
    .expect("cap <= ceiling succeeds");
  gate_guard.open();
  settle().await;

  assert_eq!(*lock(&batch_sizes), [4, 1, 1, 1, 1]);
  for (idx, stub) in stubs.iter().enumerate() {
    assert_eq!(stub.outcome(), Some(Ok((idx + 1) as u64)));
  }

  drop(producer);
  let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_cap_above_its_ceiling_is_refused() {
  let stepper = Stepper::install(26);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 2, 4, 8);
  let parts = Parts::new(answer_build(), below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let live = producer.live();
  assert!(live.set_batch(Priority::Batch, nz(4)).is_ok());
  let above = live
    .set_batch(Priority::Batch, nz(5))
    .expect_err("cap 5 above ceiling 4 must be refused");
  assert_eq!(above, AboveCeiling::new(1, nz(5), nz(4)).unwrap());

  // Holding the live handle past producer drop must not hold input open.
  drop(producer);
  advance_secs(2).await;
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  drop(live);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_snapshot_reads_the_members_as_last_sampled() {
  let stepper = Stepper::install(27);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(answer_build(), below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let snap = team.snapshot();
  assert_eq!(snap.phase(), Phase::Running);
  assert_eq!(snap.in_service(), 2);
  assert_eq!(snap.members().len(), 2);
  assert_eq!(snap.lanes().len(), 2);
  assert_eq!(snap.lanes()[0].name(), "interactive");
  assert_eq!(snap.lanes()[0].index(), 0);
  assert_eq!(snap.lanes()[1].name(), "batch");
  assert_eq!(snap.lanes()[1].index(), 1);
  assert_eq!(snap.lanes()[1].remaining(), 8);
  assert_eq!(snap.open_streams(), 0);
  assert_eq!(snap.unassigned(), 0);
  assert_eq!(snap.tombstones(), 0);
  assert_eq!(snap.tracked_keys(), 0);
  assert_eq!(snap.quarantined(), 0);
  assert_eq!(snap.suspects(), 0);

  // Hold both members, queue 2 batch items, verify lane snapshot readings.
  stepper.hold(member(0, 0));
  stepper.hold(member(1, 0));
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  let queued_snap = team.snapshot();
  assert_eq!(queued_snap.lanes()[1].queued(), 2);
  assert_eq!(queued_snap.lanes()[1].remaining(), 6);

  // Let member 0 serve both items, then sample once and inspect published rows.
  stepper.let_run(member(0, 0));
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));

  // Live timeout update takes effect at the next sample.
  team
    .live()
    .set_stall_timeout(Limit::After(Duration::from_secs(9)));
  assert_eq!(team.snapshot().stall_timeout().value(), Limit::Unlimited);
  advance_secs(1).await;
  let after = team.snapshot();
  assert_eq!(
    after.stall_timeout().value(),
    Limit::After(Duration::from_secs(9))
  );
  assert_eq!(after.stall_timeout().tier(), Tier::Live);
  assert_eq!(after.members()[0].state(), MemberState::Serving);
  assert_eq!(after.members()[0].generation(), Generation::new(0));
  assert_eq!(after.members()[0].turns(), 2);
  assert_eq!(after.members()[0].items(), 2);
  assert_eq!(after.members()[0].losses(), 0);
  assert_eq!(after.members()[0].consecutive_losses(), 0);
  assert_eq!(after.members()[0].activity(), Activity::Idle);
  assert!(after.members()[0].last_loss().is_none());

  stepper.let_run(member(1, 0));
  drop(producer);
  advance_secs(2).await;
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn the_guard_lets_every_clone_go_first() {
  #[derive(Clone)]
  struct CountedOrigin(Arc<AtomicUsize>);
  impl Drop for CountedOrigin {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }
  struct DummyClaim;
  impl Claim for DummyClaim {
    type Answer = ();
    type Fault = &'static str;
    type Origin = CountedOrigin;
    fn origin(&self) -> Self::Origin {
      CountedOrigin(Arc::new(AtomicUsize::new(0)))
    }
    fn is_withdrawn(&self) -> bool {
      false
    }
    fn settle(self, _outcome: Outcome<Self::Answer, Self::Fault>) {}
  }

  struct GatedItem {
    entered: Arc<AtomicBool>,
    gate: Arc<(Mutex<bool>, Condvar)>,
  }
  impl Drop for GatedItem {
    fn drop(&mut self) {
      self.entered.store(true, Ordering::SeqCst);
      let (lock, cv) = &*self.gate;
      let mut open = lock.lock().unwrap_or_else(|e| e.into_inner());
      while !*open {
        open = cv.wait(open).unwrap_or_else(|e| e.into_inner());
      }
    }
  }

  struct OpenCondvar(Arc<(Mutex<bool>, Condvar)>);
  impl Drop for OpenCondvar {
    fn drop(&mut self) {
      let (lock, cv) = &*self.0;
      *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
      cv.notify_all();
    }
  }

  let log = Log::default();
  let below = Below::<u64>::new(4, &log);
  let observer: Arc<dyn crate::Observer> = Arc::new(EventLog::new());
  let origin_drops = Arc::new(AtomicUsize::new(0));
  let entered = Arc::new(AtomicBool::new(false));
  let gate = Arc::new((Mutex::new(false), Condvar::new()));
  let _open_on_drop = OpenCondvar(Arc::clone(&gate));

  let mut letting = Letting::<DummyClaim, Edge<u64>>::default();
  letting.clones.push(below.edge());
  letting.clones.push(below.edge());
  letting
    .origins
    .push(CountedOrigin(Arc::clone(&origin_drops)));
  let mut swept = Spent::default();
  swept.push(One(GatedItem {
    entered: Arc::clone(&entered),
    gate: Arc::clone(&gate),
  }));
  letting.spend(swept);
  assert_eq!(below.clones(), 2);

  let guard = Guard::from_letting(letting, observer);

  let handle = std::thread::spawn(move || drop(guard));
  wait_until(
    || entered.load(Ordering::SeqCst),
    "guard reached payload drop",
  );
  // Both clones MUST already be dropped before the payload gate is opened.
  assert_eq!(
    below.clones(),
    0,
    "guard must drop every downstream clone before dropping payloads"
  );

  {
    let (lock, cv) = &*gate;
    *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
    cv.notify_all();
  }
  handle.join().expect("guard thread joined cleanly");
  assert_eq!(origin_drops.load(Ordering::SeqCst), 1);
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_supervisor_dropped_by_its_runtime_aborts_the_team() {
  // Keep the stepper on its own runtime so dropping `rt` tests supervisor cancellation without
  // releasing held members before `FramedDriver::drop` raises their stop signals.
  let stepper_rt = tokio::runtime::Builder::new_multi_thread()
    .worker_threads(1)
    .enable_time()
    .build()
    .expect("build stepper runtime");
  let stepper = Stepper::spawn_on(stepper_rt.handle(), 28);
  let rt = tokio::runtime::Builder::new_current_thread()
    .enable_time()
    .start_paused(true)
    .build()
    .expect("build runtime");
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let in_body_gate = stepper.gate();
  let mut in_body_guard = OpenOnDrop::new(in_body_gate.clone());
  let entered_item1 = Arc::new(AtomicBool::new(false));
  let saw_stopping = Arc::new(AtomicBool::new(false));
  let in_body_member = Arc::new(Mutex::new(None::<Member>));
  let item2_called = Arc::new(AtomicBool::new(false));
  let state_drops = Arc::new(AtomicUsize::new(0));

  let entered_b = Arc::clone(&entered_item1);
  let stopping_b = Arc::clone(&saw_stopping);
  let member_b = Arc::clone(&in_body_member);
  let item2_b = Arc::clone(&item2_called);
  let drops_b = Arc::clone(&state_drops);
  let build = FnBuild::new(move |who: Member| {
    let gate = in_body_gate.clone();
    let entered = Arc::clone(&entered_b);
    let stopping = Arc::clone(&stopping_b);
    let in_body = Arc::clone(&member_b);
    let item2 = Arc::clone(&item2_b);
    let drops = Arc::clone(&drops_b);
    Ok(
      FnWork::<(u64, u64)>::new(move |turn| {
        if turn.items()[0].id == 1 {
          *lock(&in_body) = Some(who);
          entered.store(true, Ordering::SeqCst);
          gate.wait();
          stopping.store(turn.is_stopping(), Ordering::SeqCst);
        } else {
          item2.store(true, Ordering::SeqCst);
        }
        for (at, item) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      })
      .with_drop(move || {
        drops.fetch_add(1, Ordering::SeqCst);
      }),
    )
  });

  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);

  let (team, producer, stub2) = rt.block_on(async {
    let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;
    let _stub1 = send_item(&producer, Priority::Batch, 1, &log).await;
    wait_until_async(
      || entered_item1.load(Ordering::SeqCst),
      "one member entered work body for item 1",
    )
    .await;
    let busy = lock(&in_body_member).expect("member entered body");
    let idle = if busy == member(0, 0) {
      member(1, 0)
    } else {
      member(0, 0)
    };
    stepper.hold(idle);
    wait_until_async(
      || !stepper.core().is_running(idle),
      "idle member parked before queuing item 2",
    )
    .await;
    let stub2 = send_item(&producer, Priority::Batch, 2, &log).await;
    (team, producer, stub2)
  });

  drop(rt);

  assert!(matches!(
    producer.try_reserve(Priority::Batch),
    Err(TryRefused::Refused(Refused::Stopped(Stopping::Aborting)))
  ));

  // Releasing the body gate and stepper lets the in-body member observe the stop raised by
  // FrameGuard and lets both members exit without taking item 2; dropping the last receiver
  // settles item 2 `Dropped`.
  in_body_guard.open();
  drop(stepper);
  drop(stepper_rt);
  wait_until(
    || state_drops.load(Ordering::SeqCst) == 2 && stub2.outcome().is_some(),
    "both members exited and queued item settled",
  );

  assert!(
    saw_stopping.load(Ordering::SeqCst),
    "FrameGuard must raise every member's stop signal on runtime drop"
  );
  assert!(!item2_called.load(Ordering::SeqCst));
  assert_eq!(stub2.outcome(), Some(Err(Unanswered::Dropped)));

  // `Team::shutdown` resolves immediately without hanging.
  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::ZERO))));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(stop.as_mut().poll(&mut cx).is_ready());
  drop(producer);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_flush_after_a_mark_that_hangs_blames_nobody() {
  let stepper = Stepper::install(29);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let flush_gate = stepper.gate();
  let mut flush_guard = OpenOnDrop::new(flush_gate.clone());

  let build = FnBuild::new(|_| {
    Ok(FnWork::<(u64, u64)>::new(|turn| {
      let items = turn.items();
      assert_eq!(items.len(), 2);
      // Answering item 0 tells its `settled` mark and runs one poll of `poll_flush`, which hangs on
      // `flush_gate` while item 1 (the sole remaining item in hand) is untouched.
      let _ = turn.answer(0, items[0].id);
      let _ = turn.answer(1, items[1].id);
      Ok(())
    }))
  });

  let team = team_opts(1, Limit::After(Duration::from_secs(3)), Limit::Unlimited);
  let resolved = resolve_opts(team, 2, 2, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let gate_for_flush = flush_gate.clone();
  below.on_flush(move || gate_for_flush.wait());

  stepper.hold(member(0, 0));
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  stepper.let_run(member(0, 0));
  settle().await;

  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), None);

  advance_secs(5).await;
  assert!(
    !observer.out_of_service().is_empty(),
    "hung flush after mark must be fenced at stall timeout"
  );
  match s2.outcome() {
    Some(Err(Unanswered::Displaced(Displacement::Lost(loss)))) => {
      assert_eq!(loss.kind(), LossKind::Stalled);
    }
    other => panic!("hung flush under Emitting must displace item 2 (never blame), got {other:?}"),
  }

  flush_guard.open();
  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn is_given_up_reads_what_the_team_settled() {
  let stepper = Stepper::install(30);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(0, &log);
  let observer = EventLog::new();
  let observed = Arc::new(Mutex::new(None::<([bool; 3], [bool; 3])>));

  let obs_b = Arc::clone(&observed);
  let build = FnBuild::new(move |_| {
    let obs = Arc::clone(&obs_b);
    Ok(FnWork::new(move |turn| {
      let items = turn.items();
      assert_eq!(items.len(), 3);
      let id0 = items[0].id;
      let id1 = items[1].id;
      assert!(turn.answer(0, id0).is_ok());
      let second = turn.emit(1, (id1, 0));
      assert!(
        matches!(second, Err(EmitError::Stopping((o, 0))) if o == id1),
        "expected Stopping(({id1}, 0)), got {second:?}"
      );
      let given_up = [
        turn.is_given_up(0),
        turn.is_given_up(1),
        turn.is_given_up(2),
      ];
      let answered = [
        turn.is_answered(0),
        turn.is_answered(1),
        turn.is_answered(2),
      ];
      *lock(&obs) = Some((given_up, answered));
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 3, 3, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  stepper.hold(member(0, 0));
  let _ = send_item(&producer, Priority::Batch, 1, &log).await;
  let _ = send_item(&producer, Priority::Batch, 2, &log).await;
  let _ = send_item(&producer, Priority::Batch, 3, &log).await;
  stepper.let_run(member(0, 0));
  settle().await;

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(5)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(2).await;
  let report = stop.await;
  assert_eq!(report.detached(), 0);

  let (given_up, answered) = lock(&observed).expect("body inspected turn flags");
  assert_eq!(given_up, [false, true, false]);
  assert_eq!(answered, [true, true, false]);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_dead_downstream_is_named() {
  let stepper = Stepper::install(31);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let build = FnBuild::new(|_| {
    Ok(FnWork::new(|turn| {
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.emit(at, (item.id, 0));
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let team = team_opts(1, Limit::Unlimited, Limit::Unlimited).with_restart_limit(3);
  let resolved = resolve_opts(team, 1, 1, 8);
  let downstream = ControlledDownstream::panic_every_send(below.edge());
  let parts = Parts::new(build, downstream, observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(1).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  advance_secs(1).await;
  let s3 = send_item(&producer, Priority::Batch, 3, &log).await;
  settle().await;

  // Hold member 0 while item 4 is queued, then advance one sample period.
  stepper.hold(member(0, 0));
  let s4 = send_item(&producer, Priority::Batch, 4, &log).await;
  advance_secs(1).await;

  for stub in [&s1, &s2, &s3] {
    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
  }
  let death = observer
    .died()
    .expect("observer must hear Event::Died within one sample period");
  assert_eq!(death.cause(), &DeathCause::Downstream);
  assert_eq!(death.member(), member(0, 0));
  assert_eq!(s4.outcome(), Some(Err(Unanswered::Stranded(death.clone()))));
  assert!(matches!(
    producer.try_reserve(Priority::Batch),
    Err(TryRefused::Refused(Refused::Stranded(ref d))) if d == &death
  ));
  assert!(observer.losses().is_empty());
  assert_eq!(
    team.snapshot().members()[0].generation(),
    Generation::new(0)
  );

  stepper.let_run(member(0, 0));
  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn the_node_below_sees_the_end_after_every_act() {
  let stepper = Stepper::install(32);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(4, &log);
  let observer = EventLog::new();
  let send_gate = stepper.gate();
  let mut send_guard = OpenOnDrop::new(send_gate.clone());
  let entered_send = Arc::new(AtomicBool::new(false));

  let build = FnBuild::new(|_| {
    Ok(FnWork::new(|turn| {
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.emit(at, (item.id, 0));
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let entered_b = Arc::clone(&entered_send);
  let gate_b = send_gate.clone();
  below.on_send(move || {
    entered_b.store(true, Ordering::SeqCst);
    gate_b.wait();
  });

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert!(entered_send.load(Ordering::SeqCst));

  // Abort with no grace while member 0 stands inside `Downstream::send`.
  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::ZERO))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(1).await;
  let report = stop.await;
  assert_eq!(report.detached(), 1);
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );

  // Driver and flusher clones drop via Guard; member 0's in-flight clone stays alive (clones == 1).
  wait_until_async(
    || below.clones() == 1,
    "only in-flight member clone remains",
  )
  .await;
  assert!(!below.ended());

  // Open the gate so `send` finishes and drops the final clone.
  send_guard.open();
  settle().await;
  wait_until_async(
    || below.ended(),
    "node below saw producer end after in-flight send returned",
  )
  .await;

  assert_eq!(below.clones(), 0);
  let entries = log.entries();
  assert!(
    entries
      .iter()
      .any(|e| matches!(e, Entry::Sent(f) if f.origin == 1)),
    "log must contain item 1's output: {entries:?}"
  );
  assert!(
    !entries
      .iter()
      .any(|e| matches!(e, Entry::Mark(Mark::Settled(_), f) if f.origin == 1)),
    "withheld mark whose act returned after finish must not be told: {entries:?}"
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_member_whose_downstream_panicked_serves_on_through_a_fresh_clone() {
  let stepper = Stepper::install(33);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let builds = Arc::new(AtomicUsize::new(0));

  let builds_b = Arc::clone(&builds);
  let build = FnBuild::new(move |_| {
    builds_b.fetch_add(1, Ordering::SeqCst);
    Ok(FnWork::new(|turn| {
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.emit(at, (item.id, 0));
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let made_before = below.clones_made();
  let dropped_before = below.clones_dropped();
  assert_eq!(builds.load(Ordering::SeqCst), 1);

  below.panic_next_send();
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );

  // Item 2 reaches the node below within two sample periods through a fresh clone on generation 0.
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  advance_secs(2).await;

  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert!(below.sent().iter().any(|&(_, (item, _))| item == 2));
  assert_eq!(
    team.snapshot().members()[0].generation(),
    Generation::new(0)
  );
  assert_eq!(builds.load(Ordering::SeqCst), 1);
  assert_eq!(below.clones_dropped(), dropped_before + 1);
  assert_eq!(below.clones_made(), made_before + 1);

  drop(producer);
  let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn unpolled_driver_future_drops_clones_before_observer_without_unwinding() {
  struct PanicOnDropDownstream {
    tag: &'static str,
    order: Arc<Mutex<Vec<&'static str>>>,
  }

  impl Clone for PanicOnDropDownstream {
    fn clone(&self) -> Self {
      Self {
        tag: self.tag,
        order: Arc::clone(&self.order),
      }
    }
  }

  impl Drop for PanicOnDropDownstream {
    fn drop(&mut self) {
      lock(&self.order).push(self.tag);
      panic!("downstream drop panic: {}", self.tag);
    }
  }

  impl crate::Downstream<u64, (u64, u64)> for PanicOnDropDownstream {
    fn poll_ready(
      &mut self,
      _cx: &mut Context<'_>,
      _parent: crate::Parent<'_, u64>,
    ) -> Poll<Result<(), crate::DownstreamClosed<()>>> {
      Poll::Ready(Ok(()))
    }

    fn send(
      &mut self,
      _parent: crate::Parent<'_, u64>,
      _output: (u64, u64),
    ) -> Result<(), crate::DownstreamClosed<(u64, u64)>> {
      Ok(())
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
      Poll::Ready(())
    }
  }

  struct PanicOnDropBuild {
    order: Arc<Mutex<Vec<&'static str>>>,
  }

  impl Drop for PanicOnDropBuild {
    fn drop(&mut self) {
      lock(&self.order).push("build");
      panic!("build drop panic");
    }
  }

  impl crate::Build for PanicOnDropBuild {
    type State = FnWork<(u64, u64)>;
    type Error = &'static str;

    fn build(&self, _who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Err(Unbuilt::Never("unused"))
    }
  }

  struct PanicOnDropObserver {
    order: Arc<Mutex<Vec<&'static str>>>,
  }

  impl Drop for PanicOnDropObserver {
    fn drop(&mut self) {
      lock(&self.order).push("observer");
      panic!("observer drop panic");
    }
  }

  impl crate::Observer for PanicOnDropObserver {
    fn observe(&self, _event: &Event) {}
  }

  let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let policy =
    crate::policy::TeamPolicy::new(crate::policy::TeamClock::monotonic(), |_| None, |_| None);
  let (tx, rx) = fairlane::channel_with(resolved.bands().clone(), policy).expect("channel");
  let (record, _token) = crate::record::Record::new();
  let quarantine = Arc::new(crate::quarantine::Quarantine::new(0));
  let late = Arc::new(crate::cell::LateMarks::new());
  let lends = Arc::new(crate::claim::LateLends::new());
  let flusher = Arc::new(crate::flusher::Flusher::new());
  assert!(
    flusher
      .cell()
      .fill(PanicOnDropDownstream {
        tag: "flusher_clone",
        order: Arc::clone(&order),
      })
      .is_ok()
  );
  let (facts_tx, facts_rx) = futures_channel::mpsc::unbounded();
  let (launch_tx, mut launch_rx) = futures_channel::oneshot::channel();
  let (shutdown_tx, mut shutdown_rx) = futures_channel::oneshot::channel();
  let (supervisor, initial_actions) = crate::supervisor::Supervisor::launch(
    resolved.team(),
    resolved.width(),
    crate::supervisor::MemberKind::Thread,
    fairlane::Moment::from_nanos(0),
  );

  let frame = crate::driver::FrameGuard {
    active: true,
    services: Arc::new(crate::requests::ServiceCell::empty()),
    record: Arc::clone(&record),
    stops: vec![None],
    member_handles: vec![None],
    flusher_handle: None,
    shutdown_tx: Some(shutdown_tx),
    launch_tx: Some(launch_tx),
    launch_slots: vec![crate::member::LaunchSlot::new()],
  };
  let observer: Arc<dyn crate::Observer> = Arc::new(PanicOnDropObserver {
    order: Arc::clone(&order),
  });
  let driver = crate::driver::Driver::<
    TokioRuntime,
    crate::driver::ThreadMode<PanicOnDropBuild, crate::body::Works<FnWork<(u64, u64)>>>,
    crate::ways::Pool<
      crate::fixtures::Item,
      Ticket,
      Priority,
      crate::policy::TeamPolicy<crate::pooled::Band<Priority>>,
    >,
    PanicOnDropDownstream,
  >::new(crate::driver::DriverConfig {
    launch: tokio::time::Instant::now(),
    team_options: resolved.team().clone(),
    supervisor,
    initial_actions,
    facts_tx,
    facts_rx,
    way: crate::fixtures::pool(tx, rx, &resolved, &record),
    quarantine,
    record,
    late,
    lends,
    flusher,
    services: Arc::new(crate::requests::ServiceCell::empty()),
    driver_clone: PanicOnDropDownstream {
      tag: "driver_clone",
      order: Arc::clone(&order),
    },
    build: Arc::new(PanicOnDropBuild {
      order: Arc::clone(&order),
    }),
    observer,
    stepper: None,
    #[cfg(feature = "replay")]
    tape: None,
    mode: core::marker::PhantomData,
  });

  // Drop the supervisor future without ever polling it.
  let future = crate::driver::Driver::run_framed(crate::driver::FramedDriver { frame, driver });
  drop(future);

  assert!(matches!(
    launch_rx.try_recv(),
    Err(futures_channel::oneshot::Canceled)
  ));
  assert!(
    shutdown_rx
      .try_recv()
      .expect("shutdown report sent")
      .is_some()
  );
  assert_eq!(
    *lock(&order),
    vec!["flusher_clone", "driver_clone", "build", "observer"]
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn cancelled_launch_keeps_panicking_build_error_out_of_supervisor_unwind() {
  struct PanicOnDropError(Arc<AtomicBool>);

  impl core::fmt::Display for PanicOnDropError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
      f.write_str("panicking build error")
    }
  }

  impl Drop for PanicOnDropError {
    fn drop(&mut self) {
      self.0.store(true, Ordering::SeqCst);
      panic!("build error drop panic");
    }
  }

  let stepper = Stepper::install(34);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build_gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(build_gate.clone());
  let dropped = Arc::new(AtomicBool::new(false));

  let dropped_b = Arc::clone(&dropped);
  let build = FnBuild::with_error(move |_who| {
    build_gate.wait();
    Err::<FnWork<(u64, u64)>, _>(Unbuilt::Never(PanicOnDropError(Arc::clone(&dropped_b))))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let mut launch = Box::pin(pooled::threads::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    resolved,
    parts,
  ));
  let _ = poll_fn(|cx| Poll::Ready(launch.as_mut().poll(cx))).await;
  settle().await;

  // Cancel the launch future before the member returns its error, then let the build return.
  drop(launch);
  gate_guard.open();
  settle().await;
  advance_secs(2).await;

  wait_until_async(
    || {
      observer.has_stopped()
        && dropped.load(Ordering::SeqCst)
        && observer.callback_panics().contains(&CallbackKind::Drop)
    },
    "cancelled launch error dropped via Guard and reported",
  )
  .await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn panicking_waker_on_launch_and_shutdown_oneshots_is_caught() {
  let stepper = Stepper::install(35);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(answer_build(), below.edge(), observer.clone()).with_stepper(&stepper);
  let mut launch = Box::pin(pooled::threads::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    resolved,
    parts,
  ));
  let panicking = super::PanickingWaker::waker();
  let mut cx = Context::from_waker(&panicking);
  assert!(launch.as_mut().poll(&mut cx).is_pending());

  settle().await;
  let (team, producer) = launch
    .await
    .expect("launch succeeds after waker panic")
    .into_parts();

  let mut stop = Box::pin(team.shutdown(Shutdown::Graceful(Deadline::unlimited())));
  assert!(stop.as_mut().poll(&mut cx).is_pending());
  drop(producer);
  advance_secs(2).await;
  let report = stop.await;
  assert_eq!(report.detached(), 0);
  assert!(observer.has_stopped());
  assert!(
    observer
      .callback_panics()
      .iter()
      .filter(|&&kind| kind == CallbackKind::Waker)
      .count()
      >= 2
  );
}

/// A part of a launch, or its refusal: it notes its drop, which panics, but never inside an unwind.
struct Shatter {
  tag: &'static str,
  order: Arc<Mutex<Vec<&'static str>>>,
}

impl Shatter {
  fn new(tag: &'static str, order: &Arc<Mutex<Vec<&'static str>>>) -> Self {
    Self {
      tag,
      order: Arc::clone(order),
    }
  }
}

impl Clone for Shatter {
  fn clone(&self) -> Self {
    Self::new(self.tag, &self.order)
  }
}

impl Drop for Shatter {
  fn drop(&mut self) {
    lock(&self.order).push(self.tag);
    if !std::thread::panicking() {
      panic!("the drop of {} panics", self.tag);
    }
  }
}

impl core::fmt::Display for Shatter {
  fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
    f.write_str(self.tag)
  }
}

impl crate::Downstream<u64, (u64, u64)> for Shatter {
  fn poll_ready(
    &mut self,
    _cx: &mut Context<'_>,
    _parent: crate::Parent<'_, u64>,
  ) -> Poll<Result<(), crate::DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(
    &mut self,
    _parent: crate::Parent<'_, u64>,
    _output: (u64, u64),
  ) -> Result<(), crate::DownstreamClosed<(u64, u64)>> {
    Ok(())
  }

  fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
    Poll::Ready(())
  }
}

impl crate::Build for Shatter {
  type State = FnWork<(u64, u64)>;
  type Error = &'static str;

  fn build(&self, _who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Err(Unbuilt::Never("never built"))
  }
}

impl crate::Observer for Shatter {
  fn observe(&self, _event: &Event) {}
}

/// Drops `value` under a catch, and answers whether that drop unwound.
fn drop_unwinds<T>(value: T) -> bool {
  std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(value))).is_err()
}

#[test]
fn parts_that_no_team_took_are_let_go_in_order_and_unwind_nothing() {
  let order = Arc::new(Mutex::new(Vec::new()));
  let parts = || {
    Parts::new(
      Shatter::new("build", &order),
      Shatter::new("downstream", &order),
      Shatter::new("observer", &order),
    )
  };
  assert!(!drop_unwinds(parts()));
  assert_eq!(
    core::mem::take(&mut *lock(&order)),
    ["downstream", "build", "observer"]
  );

  // A launch that was never polled lets them go the same way.
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let launch = pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts());
  assert!(!drop_unwinds(launch));
  assert_eq!(*lock(&order), ["downstream", "build", "observer"]);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_refusal_that_no_launch_took_is_let_go_under_a_catch() {
  let stepper = Stepper::install(37);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let order = Arc::new(Mutex::new(Vec::new()));
  let build = FnBuild::with_error({
    let order = Arc::clone(&order);
    move |_who| {
      Err::<FnWork<(u64, u64)>, _>(Unbuilt::Never(Shatter::new("the build's error", &order)))
    }
  });
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), EventLog::new()).with_stepper(&stepper);
  let mut launch = Box::pin(pooled::threads::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    resolved,
    parts,
  ));
  assert!(
    launch
      .as_mut()
      .poll(&mut Context::from_waker(Waker::noop()))
      .is_pending()
  );
  // The supervisor answers the launch, whose future is not polled again.
  advance_secs(2).await;
  assert!(lock(&order).is_empty(), "the refusal keeps its error");
  assert!(!drop_unwinds(launch));
  assert_eq!(*lock(&order), ["the build's error"]);
}

/// A waker whose last drop panics.
struct ShatterWaker {
  _shatter: Shatter,
}

impl std::task::Wake for ShatterWaker {
  fn wake(self: Arc<Self>) {
    drop(self);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_launch_and_a_shutdown_let_their_wakers_go_under_a_catch() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let order = Arc::new(Mutex::new(Vec::new()));
  let waker = |tag| {
    Waker::from(Arc::new(ShatterWaker {
      _shatter: Shatter::new(tag, &order),
    }))
  };
  let launch = |stepper: &Stepper| {
    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
    Box::pin(pooled::threads::<_, _, Ticket, _, _, _>(
      TokioRuntime,
      resolved,
      Parts::new(answer_build(), below.edge(), EventLog::new()).with_stepper(stepper),
    ))
  };

  // The waker's last clone rests in the reply's receiver, and goes with the future.
  let stepper = Stepper::install(38);
  let mut pending = launch(&stepper);
  {
    let waker = waker("the launch's waker");
    let polled = pending.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(polled.is_pending());
  }
  assert!(lock(&order).is_empty());
  assert!(!drop_unwinds(pending));
  assert_eq!(core::mem::take(&mut *lock(&order)), ["the launch's waker"]);
  advance_secs(2).await;

  let stepper = Stepper::install(39);
  let (team, producer) = launch(&stepper)
    .await
    .expect("launch succeeds")
    .into_parts();
  let mut stop = Box::pin(team.shutdown(Shutdown::Graceful(Deadline::unlimited())));
  {
    let waker = waker("the shutdown's waker");
    let polled = stop.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(polled.is_pending());
  }
  assert!(lock(&order).is_empty());
  assert!(!drop_unwinds(stop));
  assert_eq!(*lock(&order), ["the shutdown's waker"]);
  drop(producer);
  advance_secs(2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_busy_resident_gives_its_step_back_at_its_budget() {
  const ITEMS: u64 = 100;
  let core = crate::stepper::Core::new();
  let run_all = || while core.step(Waker::noop(), |ready| ready[0]) {};
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 128);
  let parts =
    Parts::new(answer_build(), below.edge(), EventLog::new()).with_stepper_core(Arc::clone(&core));
  let mut launch = Box::pin(pooled::threads::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    resolved,
    parts,
  ));
  let staffed = loop {
    if let Poll::Ready(staffed) = poll_fn(|cx| Poll::Ready(launch.as_mut().poll(cx))).await {
      break staffed;
    }
    settle().await;
    run_all();
  };
  let (team, producer) = staffed.expect("launch succeeds").into_parts();
  settle().await;
  run_all();

  // Every item is queued before the resident is stepped again.
  let mut stubs = Vec::new();
  for id in 0..ITEMS {
    stubs.push(send_item(&producer, Priority::Batch, id, &log).await);
  }
  let answered = || stubs.iter().filter(|stub| stub.outcome().is_some()).count();
  let mut before = 0;
  while before < stubs.len() {
    assert!(
      core.step(Waker::noop(), |ready| ready[0]),
      "a resident that gave its step back is still able to run"
    );
    let after = answered();
    assert!(
      after - before <= crate::member::TAKES_PER_POLL,
      "one step worked {} items",
      after - before
    );
    before = after;
  }

  core.release();
  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn immediate_snapshot_after_launch_reports_running_and_in_service() {
  let stepper = Stepper::install(36);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(answer_build(), below.edge(), observer).with_stepper(&stepper);
  let (team, producer) = pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let snap = team.snapshot();
  assert_eq!(snap.phase(), Phase::Running);
  assert_eq!(snap.in_service(), 2);
  assert_eq!(snap.members().len(), 2);
  assert!(
    snap
      .members()
      .iter()
      .all(|entry| entry.state() == MemberState::Serving)
  );

  drop(producer);
  let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[test]
#[cfg_attr(miri, ignore)]
fn stepper_releases_when_runtime_drops_and_yields_on_busy_resident() {
  use crate::park::Stepping as _;

  // Dropping the runtime while `Stepper` still lives must release parked residents.
  let rt = tokio::runtime::Builder::new_current_thread()
    .enable_time()
    .build()
    .expect("runtime");
  let stepper = Stepper::spawn_on(rt.handle(), 100);
  let core = stepper.core();
  let m = member(0, 0);
  core.enroll(m);
  core.hold(m);
  let entered = Arc::new(AtomicBool::new(false));
  let entered_t = Arc::clone(&entered);
  let core_t = Arc::clone(&core);
  let handle = std::thread::spawn(move || {
    entered_t.store(true, Ordering::Release);
    core_t.parked(m);
    core_t.ended(m);
  });
  wait_until(
    || entered.load(Ordering::Acquire),
    "resident thread reached parked",
  );
  std::thread::sleep(Duration::from_millis(20));
  drop(rt);
  handle.join().expect("resident unblocked on runtime drop");
  drop(stepper);

  // A continuously runnable resident must yield back to other runtime tasks every poll budget.
  let rt = tokio::runtime::Builder::new_current_thread()
    .enable_time()
    .build()
    .expect("runtime");
  let stepper = Stepper::spawn_on(rt.handle(), 101);
  let core = stepper.core();
  let m = member(0, 0);
  core.enroll(m);
  let stop = Arc::new(AtomicBool::new(false));
  let ticks = Arc::new(AtomicUsize::new(0));
  let stop_t = Arc::clone(&stop);
  let ticks_t = Arc::clone(&ticks);
  let core_t = Arc::clone(&core);
  let handle = std::thread::spawn(move || {
    core_t.parked(m);
    while !stop_t.load(Ordering::Acquire) {
      ticks_t.fetch_add(1, Ordering::Relaxed);
      core_t.runnable(m);
      core_t.parked(m);
    }
    core_t.ended(m);
  });
  core.activate(m);
  rt.block_on(async {
    let mut yields = 0usize;
    while ticks.load(Ordering::Relaxed) < 128 && yields < 10_000 {
      tokio::task::yield_now().await;
      yields += 1;
    }
    assert!(
      ticks.load(Ordering::Relaxed) >= 128,
      "busy resident must run across multiple stepper yield slices"
    );
    stop.store(true, Ordering::Release);
  });
  stepper.release();
  handle.join().expect("busy resident thread exited");
  drop(stepper);
  drop(rt);
}

#[test]
fn ledger_returned_recoverable_settles_batch_without_reordering() {
  use crate::{
    fact::TurnKind,
    ledger::{Action, Input, Ledger},
  };

  let mut ledger = Ledger::new(member(0, 0));
  let mut actions = Vec::new();
  ledger.handle(
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![None; 32],
    },
    &mut actions,
  );
  ledger.handle(Input::Answered(0), &mut actions);
  ledger.handle(Input::Answered(15), &mut actions);
  ledger.handle(Input::GivenUp(31), &mut actions);
  ledger.handle(
    Input::CallReturned(Err(Fault::Recoverable(()))),
    &mut actions,
  );

  let mut expected = vec![Action::Lend];
  for at in 0..32 {
    if at != 0 && at != 15 && at != 31 {
      expected.push(Action::Settle(at, OutcomeKind::Faulted));
    }
  }
  assert_eq!(actions, expected);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn flusher_sync_drop_does_not_trap_driver_in_one_poll() {
  use agnostic_lite::{AsyncSpawner, JoinHandle, LocalRuntimeLite, RuntimeLite, Yielder};

  struct DroppedHandle<O>(core::marker::PhantomData<fn() -> O>);

  impl<O> Future for DroppedHandle<O> {
    type Output = Result<O, io::Error>;

    fn poll(self: core::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
      Poll::Ready(Err(io::Error::other("dropped")))
    }
  }

  impl<O> JoinHandle<O> for DroppedHandle<O> {
    type JoinError = io::Error;

    fn abort(self) {}
  }

  #[derive(Clone, Copy)]
  struct DropSpawner;

  impl Yielder for DropSpawner {
    async fn yield_now() {
      tokio::task::yield_now().await;
    }

    async fn yield_now_local() {
      tokio::task::yield_now().await;
    }
  }

  impl AsyncSpawner for DropSpawner {
    type JoinHandle<O>
      = DroppedHandle<O>
    where
      O: Send + 'static;

    fn spawn<F>(future: F) -> Self::JoinHandle<F::Output>
    where
      F::Output: Send + 'static,
      F: Future + Send + 'static,
    {
      drop(future);
      DroppedHandle(core::marker::PhantomData)
    }
  }

  #[derive(Clone, Copy)]
  struct DropSpawnRuntime;

  impl LocalRuntimeLite for DropSpawnRuntime {
    type LocalSpawner = <TokioRuntime as LocalRuntimeLite>::LocalSpawner;
    type BlockingSpawner = <TokioRuntime as LocalRuntimeLite>::BlockingSpawner;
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
      "drop-spawn"
    }

    fn fqname() -> &'static str {
      "drop-spawn"
    }

    fn block_on<F: Future>(f: F) -> F::Output {
      <TokioRuntime as LocalRuntimeLite>::block_on(f)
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

  impl RuntimeLite for DropSpawnRuntime {
    type Spawner = DropSpawner;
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

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let policy =
    crate::policy::TeamPolicy::new(crate::policy::TeamClock::monotonic(), |_| None, |_| None);
  let (tx, rx) = fairlane::channel_with(resolved.bands().clone(), policy).expect("channel");
  let (record, _token) = crate::record::Record::new();
  let quarantine = Arc::new(crate::quarantine::Quarantine::new(0));
  let late = Arc::new(crate::cell::LateMarks::new());
  let lends = Arc::new(crate::claim::LateLends::new());
  let flusher = Arc::new(crate::flusher::Flusher::new());
  let (facts_tx, facts_rx) = futures_channel::mpsc::unbounded();
  let (launch_tx, _launch_rx) = futures_channel::oneshot::channel();
  let (shutdown_tx, _shutdown_rx) = futures_channel::oneshot::channel();
  let (mut supervisor, _) = crate::supervisor::Supervisor::launch(
    resolved.team(),
    resolved.width(),
    crate::supervisor::MemberKind::Thread,
    fairlane::Moment::from_nanos(0),
  );
  let actions = supervisor.handle(
    fairlane::Moment::from_nanos(0),
    crate::supervisor::Input::Fact(crate::fact::Fact::Built(member(0, 0))),
  );
  assert!(
    actions
      .iter()
      .any(|action| matches!(action, crate::supervisor::Action::SpawnFlusher))
  );

  let frame = crate::driver::FrameGuard {
    active: true,
    services: Arc::new(crate::requests::ServiceCell::empty()),
    record: Arc::clone(&record),
    stops: vec![None],
    member_handles: vec![None],
    flusher_handle: None,
    shutdown_tx: Some(shutdown_tx),
    launch_tx: Some(launch_tx),
    launch_slots: vec![crate::member::LaunchSlot::new()],
  };
  let driver = crate::driver::Driver::<
    DropSpawnRuntime,
    crate::driver::ThreadMode<super::AnswerBuild, crate::body::Works<super::AnswerWork>>,
    crate::ways::Pool<
      crate::fixtures::Item,
      Ticket,
      Priority,
      crate::policy::TeamPolicy<crate::pooled::Band<Priority>>,
    >,
    Edge<(u64, u64)>,
  >::new(crate::driver::DriverConfig {
    launch: tokio::time::Instant::now(),
    team_options: resolved.team().clone(),
    supervisor,
    initial_actions: vec![crate::supervisor::Action::SpawnFlusher],
    facts_tx,
    facts_rx,
    way: crate::fixtures::pool(tx, rx, &resolved, &record),
    quarantine,
    record,
    late,
    lends,
    flusher: Arc::clone(&flusher),
    services: Arc::new(crate::requests::ServiceCell::empty()),
    driver_clone: below.edge(),
    build: Arc::new(answer_build()),
    observer: Arc::new(observer),
    stepper: None,
    #[cfg(feature = "replay")]
    tape: None,
    mode: core::marker::PhantomData,
  });

  let mut future = Box::pin(crate::driver::Driver::run_framed(
    crate::driver::FramedDriver { frame, driver },
  ));
  let mut cx = Context::from_waker(Waker::noop());
  // Generations are 0-indexed: two spawns per poll reach generation 1, then generation 3.
  assert!(future.as_mut().poll(&mut cx).is_pending());
  assert_eq!(flusher.cell().standing(), Some(1));
  assert!(future.as_mut().poll(&mut cx).is_pending());
  assert_eq!(flusher.cell().standing(), Some(3));
  drop(future);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_is_started_and_enlisted() {
  struct TaskBody {
    who: Member,
    gate: AsyncGate,
  }
  impl AsyncWork for TaskBody {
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
      let who = self.who;
      let gate = self.gate.clone();
      async move {
        if who.index() == MemberIndex::new(0) {
          gate.wait().await;
        }
        let ids: Vec<u64> = turn.items().iter().map(|item| item.id).collect();
        for (at, id) in ids.into_iter().enumerate() {
          turn.emit(at, (id, 0)).await.expect("emit succeeds");
          turn.answer(at, id).expect("answer succeeds");
        }
        Ok(())
      }
    }
  }
  struct TaskBuild {
    built: Arc<Mutex<Vec<Member>>>,
    gate: AsyncGate,
  }
  impl AsyncBuild for TaskBuild {
    type State = TaskBody;
    type Error = &'static str;

    fn build(
      &self,
      who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let built = Arc::clone(&self.built);
      let gate = self.gate.clone();
      async move {
        lock(&built).push(who);
        Ok(TaskBody { who, gate })
      }
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let built = Arc::new(Mutex::new(Vec::<Member>::new()));
  let m0_gate = AsyncGate::new();
  let mut m0_guard = OpenAsyncOnDrop::new(m0_gate.clone());

  let build = TaskBuild {
    built: Arc::clone(&built),
    gate: m0_gate,
  };
  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let recorded = lock(&built).clone();
  assert_eq!(recorded.len(), 2);
  assert!(recorded.contains(&member(0, 0)));
  assert!(recorded.contains(&member(1, 0)));

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  m0_guard.open();
  settle().await;

  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));

  let events = observer.events();
  assert!(matches!(events.first(), Some(Event::Watched(_))));
  assert_eq!(observer.built().len(), 2);

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
  assert!(observer.has_stopped());
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_build_that_says_no_is_reported() {
  struct FatalWork;
  impl AsyncWork for FatalWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
      ready(Err(Fault::Fatal("lose state")))
    }
  }
  struct RefusingBuild;
  impl AsyncBuild for RefusingBuild {
    type State = FatalWork;
    type Error = &'static str;

    fn build(
      &self,
      who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(match who.generation().get() {
        0 => Ok(FatalWork),
        1 => Err(Unbuilt::Later("transient build refusal")),
        _ => Err(Unbuilt::Never("permanent build refusal")),
      })
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let team = team_opts(1, Limit::Unlimited, Limit::Unlimited)
    .with_backoff(Duration::from_secs(1))
    .with_restart_limit(5);
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(RefusingBuild, below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(3).await;

  let death = observer
    .died()
    .expect("team died after sole member retired");
  assert!(matches!(death.cause(), DeathCause::Retired(_)));
  assert_eq!(s1.outcome(), Some(Err(Unanswered::Stranded(death))));
  let losses = observer.losses();
  assert!(losses.iter().any(|r| r.loss().kind() == LossKind::Declared));
  assert!(losses.iter().any(|r| {
    r.loss().kind() == LossKind::Unbuilt && r.loss().reason().as_str() == "transient build refusal"
  }));
  let retired = observer.retired();
  assert_eq!(retired.len(), 1);
  assert_eq!(
    retired[0].cause(),
    &RetirementCause::Never("permanent build refusal".into())
  );

  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
  assert!(observer.has_stopped());
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_loss_is_reported_after_its_claims() {
  struct PanicWork;
  impl AsyncWork for PanicWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      panic!("body panic for ordering check");
    }
  }
  struct PanicBuild;
  impl AsyncBuild for PanicBuild {
    type State = PanicWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(PanicWork))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(PanicBuild, below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let (ticket, stub) = Ticket::new(1, &log);
  let outcome_at_lost = Arc::new(Mutex::new(None));
  let stub_for_hook = Arc::clone(&stub);
  let out_for_hook = Arc::clone(&outcome_at_lost);
  observer.on_event(move |event| {
    if matches!(event, Event::Lost(_)) {
      *lock(&out_for_hook) = Some(stub_for_hook.outcome());
    }
  });

  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve")
    .send(Item::new(1), ticket)
    .expect("send");
  settle().await;

  let seen = lock(&outcome_at_lost)
    .clone()
    .expect("Event::Lost was observed");
  assert!(
    matches!(seen, Some(Err(Unanswered::Blamed(_)))),
    "claim must already be settled when Event::Lost is delivered, got {seen:?}"
  );

  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_timer_is_fired_at_its_moment_or_later() {
  struct TimerWork {
    generation: u64,
    gate: AsyncGate,
  }
  impl AsyncWork for TimerWork {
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
      let generation = self.generation;
      let gate = self.gate.clone();
      async move {
        if generation < 2 {
          let _ = turn.answer(0, turn.items()[0].id);
          return Err(Fault::Fatal("trigger backoff"));
        }
        gate.wait().await;
        Ok(())
      }
    }
  }
  struct TimerBuild {
    gate: AsyncGate,
  }
  impl AsyncBuild for TimerBuild {
    type State = TimerWork;
    type Error = &'static str;

    fn build(
      &self,
      who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(TimerWork {
        generation: who.generation().get(),
        gate: self.gate.clone(),
      }))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let launch = tokio::time::Instant::now();
  let observer = EventLog::new();
  let stall_gate = AsyncGate::new();
  let mut stall_guard = OpenAsyncOnDrop::new(stall_gate.clone());

  let team = team_opts(1, Limit::After(Duration::from_secs(5)), Limit::Unlimited)
    .with_backoff(Duration::from_secs(2))
    .with_stall_notice(Some(Duration::from_secs(3)))
    .with_restart_limit(5);
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(
    TimerBuild { gate: stall_gate },
    below.edge(),
    observer.clone(),
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let _ = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let _ = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  let loss2_at = observer
    .timed()
    .into_iter()
    .filter(|(_, e)| matches!(e, Event::Lost(_)))
    .nth(1)
    .expect("second loss recorded")
    .0;

  advance_secs(3).await;
  let gen2_built_at = observer
    .timed()
    .into_iter()
    .find_map(|(t, e)| match e {
      Event::Built(b) if b.member() == member(0, 2) => Some(t),
      _ => None,
    })
    .expect("generation 2 built after backoff");
  assert!(
    gen2_built_at >= loss2_at + Duration::from_secs(2),
    "rebuild fired early: built at {gen2_built_at:?}, loss2 at {loss2_at:?}"
  );

  // Item 3 stalls at the gate: notice at >= 3s, fenced stall loss at >= 5s.
  let call_start = tokio::time::Instant::now().saturating_duration_since(launch);
  let _ = send_item(&producer, Priority::Batch, 3, &log).await;
  settle().await;
  advance_secs(7).await;

  let slow_at = observer
    .timed()
    .into_iter()
    .find_map(|(t, e)| matches!(e, Event::Slow(_)).then_some(t))
    .expect("stall notice fired");
  let fenced_at = observer
    .timed()
    .into_iter()
    .find_map(|(t, e)| match e {
      Event::Lost(report)
        if report.loss().member() == member(0, 2) && report.loss().kind() == LossKind::Stalled =>
      {
        Some(t)
      }
      _ => None,
    })
    .expect("stalled task fenced and reported");
  assert!(slow_at >= call_start + Duration::from_secs(3));
  assert!(fenced_at >= call_start + Duration::from_secs(5));

  stall_guard.open();
  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_sweep_settles_what_is_queued() {
  struct SweepWork {
    hold_gate: AsyncGate,
    batch_calls: Arc<AtomicUsize>,
  }
  impl AsyncWork for SweepWork {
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
      let hold_gate = self.hold_gate.clone();
      let batch_calls = Arc::clone(&self.batch_calls);
      async move {
        if turn.items()[0].id == 0 {
          hold_gate.wait().await;
        } else {
          batch_calls.fetch_add(1, Ordering::SeqCst);
        }
        for (at, item) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }
    }
  }
  struct SweepBuild {
    hold_gate: AsyncGate,
    batch_calls: Arc<AtomicUsize>,
  }
  impl AsyncBuild for SweepBuild {
    type State = SweepWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(SweepWork {
        hold_gate: self.hold_gate.clone(),
        batch_calls: Arc::clone(&self.batch_calls),
      }))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let hold_gate = AsyncGate::new();
  let mut hold_guard = OpenAsyncOnDrop::new(hold_gate.clone());
  let batch_calls = Arc::new(AtomicUsize::new(0));

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(
    SweepBuild {
      hold_gate,
      batch_calls: Arc::clone(&batch_calls),
    },
    below.edge(),
    observer,
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  // Occupy member 0 on item 0 while items 1..=3 queue behind it.
  let _s0 = send_item(&producer, Priority::Interactive, 0, &log).await;
  settle().await;
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  let s3 = send_item(&producer, Priority::Batch, 3, &log).await;

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(2)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(1).await;
  hold_guard.open();
  advance_secs(2).await;
  let report = stop.await;

  assert_eq!(report.detached(), 0);
  assert_eq!(batch_calls.load(Ordering::SeqCst), 0);
  for stub in [&s1, &s2, &s3] {
    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );
  }
  for id in 1..=3u64 {
    assert!(
      below.marks().iter().any(|(m, f)| {
        f.origin == id && *m == Mark::Settled(Fate::GivenUp(OutcomeKind::Stopped))
      }),
      "item {id} must receive Settled(GivenUp(Stopped))"
    );
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_stop_signal_ends_a_wait() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(async_answer_build(), below.edge(), observer);
  let (team, producer) = pooled::tasks::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(10)))));
  let first = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  assert!(first.is_pending());
  advance_secs(1).await;
  let second = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  let Poll::Ready(report) = second else {
    panic!("idle task member must exit on abort signal without waiting for 10s grace");
  };
  assert_eq!(report.detached(), 0);
  drop(producer);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_the_launch_names_the_lowest_member_whose_build_failed() {
  struct DropCountWork(Arc<AtomicUsize>);
  impl Drop for DropCountWork {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }
  impl AsyncWork for DropCountWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
      ready(Ok(()))
    }
  }
  struct MultiFailBuild(Arc<AtomicUsize>);
  impl AsyncBuild for MultiFailBuild {
    type State = DropCountWork;
    type Error = u32;

    fn build(
      &self,
      who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(match who.index().get() {
        1 => Err(Unbuilt::Never(101u32)),
        3 => Err(Unbuilt::Never(303u32)),
        _ => Ok(DropCountWork(Arc::clone(&self.0))),
      })
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let dropped_built = Arc::new(AtomicUsize::new(0));

  let resolved = resolve_opts(team_opts(4, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(
    MultiFailBuild(Arc::clone(&dropped_built)),
    below.edge(),
    observer.clone(),
  );

  let Err(unstaffed) = pooled::tasks::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts).await
  else {
    panic!("launch with failing members 1 and 3 must fail");
  };
  let LaunchFailure::Member(failure) = unstaffed.cause() else {
    panic!("expected Member failure, got {:?}", unstaffed.cause());
  };
  assert_eq!(failure.member(), MemberIndex::new(1));
  assert!(
    matches!(failure.cause(), BuildFailure::Refused(101)),
    "expected member 1's own error 101, got {:?}",
    failure.cause()
  );
  advance_secs(2).await;
  assert!(observer.has_stopped());
  assert_eq!(
    dropped_built.load(Ordering::SeqCst),
    2,
    "built members 0 and 2 must be signalled and exit"
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_constructor_that_is_dropped_stops_its_launch() {
  struct DropCountWork {
    who: Member,
    m0_dropped: Arc<AtomicUsize>,
  }
  impl Drop for DropCountWork {
    fn drop(&mut self) {
      if self.who.index() == MemberIndex::new(0) {
        self.m0_dropped.fetch_add(1, Ordering::SeqCst);
      }
    }
  }
  impl AsyncWork for DropCountWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
      ready(Ok(()))
    }
  }
  struct GatedBuild {
    m1_gate: AsyncGate,
    m1_entered: Arc<AtomicBool>,
    m0_dropped: Arc<AtomicUsize>,
  }
  impl AsyncBuild for GatedBuild {
    type State = DropCountWork;
    type Error = &'static str;

    fn build(
      &self,
      who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let m1_gate = self.m1_gate.clone();
      let m1_entered = Arc::clone(&self.m1_entered);
      let m0_dropped = Arc::clone(&self.m0_dropped);
      async move {
        if who.index() == MemberIndex::new(1) {
          m1_entered.store(true, Ordering::SeqCst);
          m1_gate.wait().await;
        }
        Ok(DropCountWork { who, m0_dropped })
      }
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let m1_gate = AsyncGate::new();
  let mut m1_guard = OpenAsyncOnDrop::new(m1_gate.clone());
  let m0_dropped = Arc::new(AtomicUsize::new(0));
  let m1_entered = Arc::new(AtomicBool::new(false));

  let build = GatedBuild {
    m1_gate,
    m1_entered: Arc::clone(&m1_entered),
    m0_dropped: Arc::clone(&m0_dropped),
  };
  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone());

  {
    let mut launch = Box::pin(pooled::tasks::<_, _, Ticket, _, _, _>(
      TokioRuntime,
      resolved,
      parts,
    ));
    let first = poll_fn(|cx| Poll::Ready(launch.as_mut().poll(cx))).await;
    assert!(first.is_pending());
    settle().await;
    assert!(m1_entered.load(Ordering::SeqCst));
    drop(launch);
  }

  advance_secs(2).await;
  assert!(observer.has_stopped());
  m1_guard.open();
  settle().await;
  assert_eq!(m0_dropped.load(Ordering::SeqCst), 1);
}

#[test]
#[cfg_attr(miri, ignore)]
fn task_a_launch_whose_supervisor_is_dropped_is_refused() {
  struct GatedBuild {
    m0_built: Arc<AtomicBool>,
    m1_entered: Arc<AtomicBool>,
    m1_gate: AsyncGate,
  }
  impl AsyncBuild for GatedBuild {
    type State = super::AsyncAnswerWork;
    type Error = &'static str;

    fn build(
      &self,
      who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      let m0_built = Arc::clone(&self.m0_built);
      let m1_entered = Arc::clone(&self.m1_entered);
      let m1_gate = self.m1_gate.clone();
      async move {
        if who.index() == MemberIndex::new(0) {
          m0_built.store(true, Ordering::SeqCst);
        } else {
          m1_entered.store(true, Ordering::SeqCst);
          m1_gate.wait().await;
        }
        Ok(super::AsyncAnswerWork)
      }
    }
  }

  let rt = tokio::runtime::Builder::new_current_thread()
    .enable_time()
    .start_paused(true)
    .build()
    .expect("build test runtime");
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let m1_gate = AsyncGate::new();
  let mut m1_guard = OpenAsyncOnDrop::new(m1_gate.clone());
  let m0_built = Arc::new(AtomicBool::new(false));
  let m1_entered = Arc::new(AtomicBool::new(false));

  let build = GatedBuild {
    m0_built: Arc::clone(&m0_built),
    m1_entered: Arc::clone(&m1_entered),
    m1_gate,
  };
  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer);

  let mut launch = Box::pin(pooled::tasks::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    resolved,
    parts,
  ));
  rt.block_on(async {
    let first = poll_fn(|cx| Poll::Ready(launch.as_mut().poll(cx))).await;
    assert!(first.is_pending());
    settle().await;
    assert!(m0_built.load(Ordering::SeqCst));
    assert!(m1_entered.load(Ordering::SeqCst));
  });

  drop(rt);

  let mut cx = Context::from_waker(Waker::noop());
  let polled = launch.as_mut().poll(&mut cx);
  let Poll::Ready(Err(unstaffed)) = polled else {
    panic!("dropped supervisor must refuse launch immediately, got pending or Ok");
  };
  let LaunchFailure::Member(failure) = unstaffed.cause() else {
    panic!("expected Member failure, got {:?}", unstaffed.cause());
  };
  assert_eq!(failure.member(), MemberIndex::new(1));
  let BuildFailure::Thread(error) = failure.cause() else {
    panic!("expected BuildFailure::Thread, got {:?}", failure.cause());
  };
  assert_eq!(error.kind(), io::ErrorKind::Other);

  m1_guard.open();
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_p25_a_spin_on_a_closed_downstream_is_stalled() {
  struct SpinWork {
    gates: [AsyncGate; 4],
    replies: Arc<Mutex<Vec<&'static str>>>,
  }
  impl AsyncWork for SpinWork {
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
      let gates = self.gates.clone();
      let replies = Arc::clone(&self.replies);
      async move {
        let id = turn.items()[0].id;
        let r0 = match turn.emit(0, (id, 0)).await {
          Err(EmitError::Closed(_)) => "closed",
          _ => "other",
        };
        lock(&replies).push(r0);
        gates[0].wait().await;
        for (seq, gate) in [(1u64, &gates[1]), (2, &gates[2]), (3, &gates[3])] {
          let r = match turn.emit(0, (id, seq)).await {
            Err(EmitError::GivenUp(_)) => "given_up",
            _ => "other",
          };
          lock(&replies).push(r);
          gate.wait().await;
        }
        Ok(())
      }
    }
  }
  struct SpinBuild {
    gates: [AsyncGate; 4],
    replies: Arc<Mutex<Vec<&'static str>>>,
  }
  impl AsyncBuild for SpinBuild {
    type State = SpinWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(SpinWork {
        gates: self.gates.clone(),
        replies: Arc::clone(&self.replies),
      }))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let g1 = AsyncGate::new();
  let g2 = AsyncGate::new();
  let g3 = AsyncGate::new();
  let g4 = AsyncGate::new();
  let mut guard1 = OpenAsyncOnDrop::new(g1.clone());
  let mut guard2 = OpenAsyncOnDrop::new(g2.clone());
  let mut guard3 = OpenAsyncOnDrop::new(g3.clone());
  let mut guard4 = OpenAsyncOnDrop::new(g4.clone());
  let replies = Arc::new(Mutex::new(Vec::<&'static str>::new()));

  let team = team_opts(1, Limit::After(Duration::from_secs(3)), Limit::Unlimited);
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(
    SpinBuild {
      gates: [g1, g2, g3, g4],
      replies: Arc::clone(&replies),
    },
    below.edge(),
    observer.clone(),
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  below.close();
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(1).await;
  guard1.open();
  settle().await;

  advance_secs(1).await;
  guard2.open();
  settle().await;

  advance_secs(1).await;
  guard3.open();
  settle().await;

  advance_secs(1).await;
  assert_eq!(
    *lock(&replies),
    ["closed", "given_up", "given_up", "given_up"]
  );
  assert!(
    observer
      .losses()
      .iter()
      .any(|r| r.loss().kind() == LossKind::Stalled),
    "spinning on refused emit must not reset silence; task member must be fenced Stalled"
  );
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );

  guard4.open();
  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_door_its_body_leaves_unpolled_is_passed_on_and_blames_nobody() {
  /// Item 1's door is polled once and then left open; any other item is emitted and answered.
  struct LeaveDoorWork;
  impl AsyncWork for LeaveDoorWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      let mut door = Box::pin(turn.emit(0, (id, 0)));
      if id == 1 {
        let mut polled = false;
        poll_fn(|cx| {
          if !polled {
            polled = true;
            assert!(door.as_mut().poll(cx).is_pending());
          }
          Poll::<()>::Pending
        })
        .await;
      }
      let _ = door.await;
      let _ = turn.answer(0, id);
      Ok(())
    }
  }
  struct LeaveDoorBuild;
  impl AsyncBuild for LeaveDoorBuild {
    type State = LeaveDoorWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(LeaveDoorWork))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(0, &log);
  let observer = EventLog::new();
  let team = team_opts(2, Limit::After(Duration::from_secs(5)), Limit::Unlimited);
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(LeaveDoorBuild, below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  assert_eq!(below.permits(), 2, "both members wait for room below");

  // The one unit goes to the older wait, whose member is woken, leaves its door unpolled, and
  // parks: its sample reads the wait unattended, and the driver passes the unit on.
  below.widen(1);
  settle().await;
  assert_eq!(below.idle_grants().len(), 1);
  advance_secs(3).await;
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert!(below.idle_grants().is_empty());
  assert_eq!(s1.outcome(), None);

  // The member that parked beside its open door is silent, and is fenced at the stall timeout: the
  // item is displaced, and blamed for nothing.
  advance_secs(7).await;
  match s1.outcome() {
    Some(Err(Unanswered::Displaced(Displacement::Lost(loss)))) => {
      assert_eq!(loss.kind(), LossKind::Stalled);
    }
    other => panic!("item 1 must be displaced by a stall, and not blamed: {other:?}"),
  }
  assert_eq!(team.snapshot().quarantined(), 0);

  drop(producer);
  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_waker_that_panics_inside_a_take_costs_no_item() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 4, 4, 4);
  let parts = Parts::new(async_answer_build(), below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  // Let member 0 park its receive wait in ReceiverCell first.
  settle().await;

  // Fill the Batch lane synchronously without yielding so member 0 stays parked in ReceiverCell
  // until the 5th reserve registers its panicking waker.
  let mut stubs = Vec::with_capacity(4);
  for id in 1..=4u64 {
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .try_reserve(Priority::Batch)
      .expect("try_reserve succeeds while Batch lane has room")
      .send(Item::new(id), ticket)
      .expect("send succeeds");
    stubs.push((id, stub));
  }

  let mut waiter = Box::pin(producer.reserve(Priority::Batch));
  let panicking = super::PanickingWaker::waker();
  let mut cx = Context::from_waker(&panicking);
  assert!(waiter.as_mut().poll(&mut cx).is_pending());

  settle().await;

  for (id, stub) in &stubs {
    assert_eq!(stub.outcome(), Some(Ok(*id)));
  }
  assert!(observer.callback_panics().contains(&CallbackKind::Waker));
  assert!(observer.losses().is_empty());
  assert_eq!(
    team.snapshot().members()[0].generation(),
    Generation::new(0)
  );

  drop(waiter);
  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_flusher_whose_last_flush_panics_still_ends_the_stop() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(async_answer_build(), below.edge(), observer.clone());
  let (team, producer) = pooled::tasks::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;
  drop(producer);

  below.panic_next_flush();
  let mut stop = pin!(team.shutdown(Shutdown::Graceful(Deadline::unlimited())));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(5).await;

  let resolved_stop = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  let Poll::Ready(report) = resolved_stop else {
    panic!("shutdown must still resolve when the last flush panics");
  };
  assert_eq!(report.detached(), 0);
  assert!(
    observer
      .callback_panics()
      .contains(&CallbackKind::PollFlush)
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_stop_that_ends_a_wait_for_room_hands_the_output_back() {
  struct TrackedOut(Arc<AtomicUsize>);
  impl Drop for TrackedOut {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }
  struct EmitWork {
    drops: Arc<AtomicUsize>,
    checked: Arc<AtomicBool>,
  }
  impl AsyncWork for EmitWork {
    type Item = Item;
    type Output = TrackedOut;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
      let drops = Arc::clone(&self.drops);
      let checked = Arc::clone(&self.checked);
      async move {
        let id = turn.items()[0].id;
        let result = turn.emit(0, TrackedOut(Arc::clone(&drops))).await;
        let Err(EmitError::Stopping(returned)) = result else {
          panic!("expected EmitError::Stopping with output handed back");
        };
        assert_eq!(
          drops.load(Ordering::SeqCst),
          0,
          "output must not be dropped before being handed back to the body"
        );
        drop(returned);
        assert_eq!(
          drops.load(Ordering::SeqCst),
          1,
          "output must be dropped once, by the body"
        );
        assert_eq!(
          turn
            .answer(0, id)
            .expect_err("already settled")
            .into_inner(),
          id
        );
        checked.store(true, Ordering::SeqCst);
        Ok(())
      }
    }
  }
  struct EmitBuild {
    drops: Arc<AtomicUsize>,
    checked: Arc<AtomicBool>,
  }
  impl AsyncBuild for EmitBuild {
    type State = EmitWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(EmitWork {
        drops: Arc::clone(&self.drops),
        checked: Arc::clone(&self.checked),
      }))
    }
  }

  let log = Log::default();
  let below = Below::<TrackedOut>::new(0, &log);
  let observer = EventLog::new();
  let out_drops = Arc::new(AtomicUsize::new(0));
  let body_checked = Arc::new(AtomicBool::new(false));

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(
    EmitBuild {
      drops: Arc::clone(&out_drops),
      checked: Arc::clone(&body_checked),
    },
    below.edge(),
    observer,
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(s1.outcome(), None);

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(5)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(2).await;
  let report = stop.await;

  assert_eq!(report.detached(), 0);
  assert!(body_checked.load(Ordering::SeqCst));
  assert_eq!(out_drops.load(Ordering::SeqCst), 1);
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_downstream_that_panics_in_emit_gives_its_item_up() {
  struct PanicEmitWork {
    kind: CallbackKind,
    checked: Arc<AtomicBool>,
  }
  impl AsyncWork for PanicEmitWork {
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
      let kind = self.kind;
      let checked = Arc::clone(&self.checked);
      async move {
        let id = turn.items()[0].id;
        let first = turn.emit(0, (id, 0)).await;
        if kind == CallbackKind::Send {
          assert!(first.is_ok(), "expected Ok(()), got {first:?}");
        } else {
          assert!(
            matches!(first, Err(EmitError::GivenUp((o, 0))) if o == id),
            "expected GivenUp(({id}, 0)), got {first:?}"
          );
        }
        assert!(turn.is_given_up(0));
        let second = turn.emit(0, (id, 1)).await;
        assert!(
          matches!(second, Err(EmitError::GivenUp((o, 1))) if o == id),
          "expected GivenUp(({id}, 1)), got {second:?}"
        );
        assert_eq!(
          turn
            .answer(0, id)
            .expect_err("already settled")
            .into_inner(),
          id
        );
        checked.store(true, Ordering::SeqCst);
        Ok(())
      }
    }
  }
  struct PanicEmitBuild {
    kind: CallbackKind,
    checked: Arc<AtomicBool>,
  }
  impl AsyncBuild for PanicEmitBuild {
    type State = PanicEmitWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(PanicEmitWork {
        kind: self.kind,
        checked: Arc::clone(&self.checked),
      }))
    }
  }

  for kind in [CallbackKind::PollReady, CallbackKind::Send] {
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let body_checked = Arc::new(AtomicBool::new(false));

    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
    let parts = Parts::new(
      PanicEmitBuild {
        kind,
        checked: Arc::clone(&body_checked),
      },
      below.edge(),
      observer.clone(),
    );
    let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();

    if kind == CallbackKind::PollReady {
      below.panic_next_ready();
    } else {
      below.panic_next_send();
    }
    let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    settle().await;

    assert!(body_checked.load(Ordering::SeqCst), "{kind:?}");
    assert_eq!(
      s1.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered))),
      "{kind:?}"
    );
    assert!(observer.callback_panics().contains(&kind), "{kind:?}");
    assert!(observer.losses().is_empty(), "{kind:?}");
    assert_eq!(
      team.snapshot().members()[0].generation(),
      Generation::new(0),
      "{kind:?}"
    );

    let stop = pin!(team.shutdown(Shutdown::Graceful(Deadline::unlimited())));
    drop(producer);
    advance_secs(2).await;
    let _ = stop.await;
  }

  // Case 3 (`clone` panics inside `emit`).
  {
    struct ClonePanicWork {
      hold_gate: AsyncGate,
      below: Below<(u64, u64)>,
      checked: Arc<AtomicBool>,
    }
    impl AsyncWork for ClonePanicWork {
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
        let hold_gate = self.hold_gate.clone();
        let below = self.below.clone();
        let checked = Arc::clone(&self.checked);
        async move {
          if turn.items()[0].id == 0 {
            hold_gate.wait().await;
            let _ = turn.answer(0, 0);
            return Ok(());
          }
          assert_eq!(turn.items().len(), 2);
          let id0 = turn.items()[0].id;
          let id1 = turn.items()[1].id;
          let r0 = turn.emit(0, (id0, 0)).await;
          assert!(
            matches!(r0, Err(EmitError::Stopping((o, 0))) if o == id0),
            "expected Stopping(({id0}, 0)), got {r0:?}"
          );
          below.panic_next_clone();
          let r1 = turn.emit(1, (id1, 0)).await;
          assert!(
            matches!(r1, Err(EmitError::GivenUp((o, 0))) if o == id1),
            "expected GivenUp(({id1}, 0)), got {r1:?}"
          );
          assert!(turn.is_given_up(1));
          let r1_again = turn.emit(1, (id1, 1)).await;
          assert!(
            matches!(r1_again, Err(EmitError::GivenUp((o, 1))) if o == id1),
            "expected GivenUp(({id1}, 1)), got {r1_again:?}"
          );
          assert_eq!(
            turn
              .answer(1, id1)
              .expect_err("already settled")
              .into_inner(),
            id1
          );
          checked.store(true, Ordering::SeqCst);
          Ok(())
        }
      }
    }
    struct ClonePanicBuild {
      hold_gate: AsyncGate,
      below: Below<(u64, u64)>,
      checked: Arc<AtomicBool>,
    }
    impl AsyncBuild for ClonePanicBuild {
      type State = ClonePanicWork;
      type Error = &'static str;

      fn build(
        &self,
        _who: Member,
      ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
        ready(Ok(ClonePanicWork {
          hold_gate: self.hold_gate.clone(),
          below: self.below.clone(),
          checked: Arc::clone(&self.checked),
        }))
      }
    }

    let log = Log::default();
    let below = Below::<(u64, u64)>::new(0, &log);
    let observer = EventLog::new();
    let hold_gate = AsyncGate::new();
    let mut hold_guard = OpenAsyncOnDrop::new(hold_gate.clone());
    let body_checked = Arc::new(AtomicBool::new(false));

    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 2, 2, 8);
    let parts = Parts::new(
      ClonePanicBuild {
        hold_gate,
        below: below.clone(),
        checked: Arc::clone(&body_checked),
      },
      below.edge(),
      observer.clone(),
    );
    let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;

    let _s0 = send_item(&producer, Priority::Interactive, 0, &log).await;
    settle().await;
    let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    hold_guard.open();
    settle().await;

    let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(10)))));
    let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
    advance_secs(2).await;
    let report = stop.await;

    assert_eq!(report.detached(), 0);
    assert!(body_checked.load(Ordering::SeqCst));
    assert_eq!(
      s1.outcome(),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );
    assert_eq!(
      s2.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
    assert!(observer.callback_panics().contains(&CallbackKind::Clone));
    assert!(observer.losses().is_empty());
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_downstream_that_cannot_be_cloned_costs_a_rebuild() {
  struct LifecycleWork {
    who: Member,
    m0_gate: AsyncGate,
    m0_blocked_once: Arc<AtomicBool>,
    served_by: Arc<Mutex<Vec<Member>>>,
    lifecycle: Arc<Mutex<Vec<(Member, &'static str)>>>,
  }
  impl Drop for LifecycleWork {
    fn drop(&mut self) {
      lock(&self.lifecycle).push((self.who, "dropped"));
    }
  }
  impl AsyncWork for LifecycleWork {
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
      let who = self.who;
      let m0_gate = self.m0_gate.clone();
      let m0_blocked_once = Arc::clone(&self.m0_blocked_once);
      let served_by = Arc::clone(&self.served_by);
      async move {
        if who == member(0, 0) && !m0_blocked_once.swap(true, Ordering::SeqCst) {
          m0_gate.wait().await;
        }
        lock(&served_by).push(who);
        for (at, item) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }
    }
  }
  struct LifecycleBuild {
    m0_gate: AsyncGate,
    m0_blocked_once: Arc<AtomicBool>,
    served_by: Arc<Mutex<Vec<Member>>>,
    lifecycle: Arc<Mutex<Vec<(Member, &'static str)>>>,
  }
  impl AsyncBuild for LifecycleBuild {
    type State = LifecycleWork;
    type Error = &'static str;

    fn build(
      &self,
      who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      lock(&self.lifecycle).push((who, "built"));
      ready(Ok(LifecycleWork {
        who,
        m0_gate: self.m0_gate.clone(),
        m0_blocked_once: Arc::clone(&self.m0_blocked_once),
        served_by: Arc::clone(&self.served_by),
        lifecycle: Arc::clone(&self.lifecycle),
      }))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let lifecycle = Arc::new(Mutex::new(Vec::<(Member, &'static str)>::new()));
  let served_by = Arc::new(Mutex::new(Vec::<Member>::new()));
  let m0_gate = AsyncGate::new();
  let mut m0_guard = OpenAsyncOnDrop::new(m0_gate.clone());
  let m0_blocked_once = Arc::new(AtomicBool::new(false));

  let build = LifecycleBuild {
    m0_gate,
    m0_blocked_once,
    served_by: Arc::clone(&served_by),
    lifecycle: Arc::clone(&lifecycle),
  };
  let downstream = ControlledDownstream::panic_on_clone(below.edge(), 3);
  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, downstream, observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  advance_secs(2).await;

  assert!(observer.callback_panics().contains(&CallbackKind::Clone));
  let losses = observer.losses();
  assert_eq!(losses.len(), 1);
  assert_eq!(losses[0].loss().member(), member(1, 0));
  assert_eq!(losses[0].loss().kind(), LossKind::Crashed);
  assert_eq!(losses[0].loss().in_hand(), 0);

  let steps = lock(&lifecycle).clone();
  let dropped_0 = steps
    .iter()
    .position(|&(m, kind)| m == member(1, 0) && kind == "dropped")
    .expect("member 1 gen 0 dropped");
  let built_1 = steps
    .iter()
    .position(|&(m, kind)| m == member(1, 1) && kind == "built")
    .expect("member 1 gen 1 built");
  assert!(
    dropped_0 < built_1,
    "gen 0 state must drop before gen 1 builds: {steps:?}"
  );

  // Send two items: member 0 blocks on its first item, guaranteeing member 1 (gen 1) serves.
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  assert!(lock(&served_by).contains(&member(1, 1)));

  m0_guard.open();
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));

  drop(producer);
  let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_two_stops_in_one_sample_period_abort() {
  struct HoldFirstWork(AsyncGate);
  impl AsyncWork for HoldFirstWork {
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
      let gate = self.0.clone();
      async move {
        if turn.items()[0].id == 0 {
          gate.wait().await;
        }
        for (at, item) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }
    }
  }
  struct HoldFirstBuild(AsyncGate);
  impl AsyncBuild for HoldFirstBuild {
    type State = HoldFirstWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(HoldFirstWork(self.0.clone())))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let hold_gate = AsyncGate::new();
  let mut hold_guard = OpenAsyncOnDrop::new(hold_gate.clone());

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(HoldFirstBuild(hold_gate), below.edge(), observer);
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let _s0 = send_item(&producer, Priority::Interactive, 0, &log).await;
  settle().await;
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(2)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  drop(producer);

  advance_secs(1).await;
  hold_guard.open();
  advance_secs(2).await;
  let report = stop.await;
  assert_eq!(report.detached(), 0);
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting))),
    "abort must win over graceful raised in the same sample period"
  );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_the_end_of_input_stops_a_team_gracefully() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(async_answer_build(), below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  drop(producer);
  advance_secs(2).await;

  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert!(observer.has_stopped());
  assert_eq!(team.snapshot().phase(), Phase::Stopped);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_graceful_stop_becomes_an_abort_at_its_deadline() {
  struct GatedItem1Work(AsyncGate);
  impl AsyncWork for GatedItem1Work {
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
      let gate = self.0.clone();
      async move {
        if turn.items()[0].id == 1 {
          gate.wait().await;
        }
        for (at, item) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }
    }
  }
  struct GatedItem1Build(AsyncGate);
  impl AsyncBuild for GatedItem1Build {
    type State = GatedItem1Work;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(GatedItem1Work(self.0.clone())))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(GatedItem1Build(gate), below.edge(), observer);
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;

  let mut stop = pin!(team.shutdown(Shutdown::Graceful(Deadline::after(Duration::from_secs(2)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(1).await;
  assert!(matches!(
    producer.try_reserve(Priority::Batch),
    Err(TryRefused::Refused(Refused::Stopped(Stopping::Graceful)))
  ));
  assert_eq!(s2.outcome(), None);

  advance_secs(2).await;
  let report = stop.await;
  assert_eq!(report.detached(), 0);
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  assert_eq!(
    s2.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
  gate_guard.open();
  settle().await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_deadlines_grace_lets_a_turn_return() {
  struct WaitsForRoom(Arc<AtomicBool>);
  impl AsyncWork for WaitsForRoom {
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
      let handed_back = Arc::clone(&self.0);
      async move {
        let id = turn.items()[0].id;
        let sent = turn.emit(0, (id, 0)).await;
        handed_back.store(
          matches!(sent, Err(EmitError::Stopping(_))),
          Ordering::SeqCst,
        );
        Ok(())
      }
    }
  }
  struct WaitsForRoomBuild(Arc<AtomicBool>);
  impl AsyncBuild for WaitsForRoomBuild {
    type State = WaitsForRoom;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(WaitsForRoom(Arc::clone(&self.0))))
    }
  }

  let log = Log::default();
  // No room below: the body waits in its emit, until the stop ends the wait.
  let below = Below::<(u64, u64)>::new(0, &log);
  let observer = EventLog::new();
  let handed_back = Arc::new(AtomicBool::new(false));

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(
    WaitsForRoomBuild(Arc::clone(&handed_back)),
    below.edge(),
    observer,
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;

  let deadline =
    Deadline::after(Duration::from_secs(2)).with_grace(Grace::after(Duration::from_secs(60)));
  let mut stop = pin!(team.shutdown(Shutdown::Graceful(deadline)));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  // Read at the sample of 1 s: the deadline is at 3 s.
  advance_secs(2).await;
  assert_eq!(s1.outcome(), None, "the graceful stop waits for its turn");

  advance_secs(2).await;
  let stopped = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  let Poll::Ready(report) = stopped else {
    panic!("the stop ends once its turn has returned, long before its grace is over");
  };
  assert_eq!(report.detached(), 0);
  assert!(
    handed_back.load(Ordering::SeqCst),
    "the task was polled again after the deadline, and its body returned"
  );
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Stopped(Stopping::Aborting)))
  );
}

/// What a task member's `finish` does, with its tail.
type AsyncHook = Arc<
  dyn for<'t> Fn(
      &'t mut AsyncTail<'_, (u64, u64)>,
    ) -> core::pin::Pin<Box<dyn Future<Output = ()> + Send + 't>>
    + Send
    + Sync,
>;

/// Answers each item, and does what it was given in its `finish`.
struct Hooked(AsyncHook);

impl AsyncWork for Hooked {
  type Item = Item;
  type Output = (u64, u64);
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  async fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut AsyncTurn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    let id = turn.items()[0].id;
    let _ = turn.answer(0, id);
    Ok(())
  }

  async fn finish(&mut self, _stream: &mut (), tail: &mut AsyncTail<'_, Self::Output>) {
    (self.0)(tail).await;
  }
}

struct HookedBuild(AsyncHook);

impl AsyncBuild for HookedBuild {
  type State = Hooked;
  type Error = &'static str;

  fn build(
    &self,
    _who: Member,
  ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
    ready(Ok(Hooked(Arc::clone(&self.0))))
  }
}

/// A team of one task member, over `below`, whose hook does `hook`: it answered one item, and every
/// producer of it is gone, so its input ended, and its hook was called.
async fn hooked(below: &Below<(u64, u64)>, log: &Log, hook: AsyncHook) -> Team {
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(HookedBuild(hook), below.edge(), EventLog::new());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  let answered = send_item(&producer, Priority::Batch, 1, log).await;
  settle().await;
  assert_eq!(answered.outcome(), Some(Ok(1)));
  drop(producer);
  advance_secs(1).await;
  team
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_graceful_stop_finishes_the_member_that_worked() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let hook: AsyncHook = Arc::new(|tail| {
    Box::pin(async move {
      tokio::task::yield_now().await;
      let _ = tail.emit((1, 1)).await;
    })
  });
  let team = hooked(&below, &log, hook).await;
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!((report.finished(), report.detached()), (1, 0));
  let sent = below.sent();
  assert!(matches!(sent[..], [(_, (1, 1))]), "{sent:?}");
  assert!(matches!(
    log
      .entries()
      .iter()
      .filter(|entry| matches!(entry, Entry::Mark(Mark::Settled(_), _) | Entry::Tail(_)))
      .collect::<Vec<_>>()[..],
    [Entry::Mark(..), Entry::Tail(_)]
  ));
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_tail_that_is_let_go_leaves_no_wait() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(0, &log);
  let gate = AsyncGate::new();
  let waited = Arc::new(AtomicBool::new(false));
  let hook: AsyncHook = {
    let (gate, waited) = (gate.clone(), Arc::clone(&waited));
    Arc::new(move |tail| {
      let (gate, waited) = (gate.clone(), Arc::clone(&waited));
      Box::pin(async move {
        {
          let mut emit = pin!(tail.emit((1, 1)));
          let polled = poll_fn(|cx| Poll::Ready(emit.as_mut().poll(cx))).await;
          waited.store(polled.is_pending(), Ordering::SeqCst);
        }
        gate.wait().await;
      })
    })
  };
  let team = hooked(&below, &log, hook).await;
  assert!(waited.load(Ordering::SeqCst), "there is no room below");
  assert_eq!(below.permits(), 0, "nobody stands in the line below");
  gate.open();
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!((report.finished(), report.detached()), (1, 0));
  assert!(below.sent().is_empty());
}

/// Polls `future` with a waker of its own, and only once that one was woken, as a combinator over
/// several futures does: a wake of its task alone does not reach it.
async fn once_woken<F: Future>(future: F) -> F::Output {
  struct Own {
    woken: AtomicBool,
    task: Mutex<Option<Waker>>,
  }

  impl std::task::Wake for Own {
    fn wake(self: Arc<Self>) {
      self.woken.store(true, Ordering::SeqCst);
      let task = lock(&self.task).take();
      if let Some(task) = task {
        task.wake();
      }
    }
  }

  let own = Arc::new(Own {
    woken: AtomicBool::new(true),
    task: Mutex::new(None),
  });
  let waker = Waker::from(Arc::clone(&own));
  let mut future = pin!(future);
  poll_fn(|cx| {
    *lock(&own.task) = Some(cx.waker().clone());
    if own.woken.swap(false, Ordering::SeqCst) {
      future.as_mut().poll(&mut Context::from_waker(&waker))
    } else {
      Poll::Pending
    }
  })
  .await
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_finish_that_waits_for_the_stop_ends_at_an_abort() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let (waits, returned) = (
    Arc::new(AtomicBool::new(false)),
    Arc::new(AtomicBool::new(false)),
  );
  let hook: AsyncHook = {
    let (waits, returned) = (Arc::clone(&waits), Arc::clone(&returned));
    Arc::new(move |tail| {
      let (waits, returned) = (Arc::clone(&waits), Arc::clone(&returned));
      Box::pin(async move {
        waits.store(true, Ordering::SeqCst);
        once_woken(tail.stopping()).await;
        returned.store(true, Ordering::SeqCst);
      })
    })
  };
  let team = hooked(&below, &log, hook).await;
  assert!(waits.load(Ordering::SeqCst));
  assert!(
    !returned.load(Ordering::SeqCst),
    "a graceful stop wakes no such wait"
  );

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(10)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(1).await;
  assert!(returned.load(Ordering::SeqCst));
  let stopped = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  let Poll::Ready(report) = stopped else {
    panic!("the stop ends once its hook has returned, long before its grace is over");
  };
  assert_eq!((report.finished(), report.detached()), (1, 0));
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_stops_report_counts_each_outcome() {
  struct FailsTheSecond(AsyncGate);
  impl AsyncWork for FailsTheSecond {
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
      let gate = self.0.clone();
      async move {
        let id = turn.items()[0].id;
        if id == 2 {
          return Err(Fault::Recoverable("the call fails, and its state is kept"));
        }
        gate.wait().await;
        let _ = turn.answer(0, id);
        Ok(())
      }
    }
  }
  struct FailsTheSecondBuild(AsyncGate);
  impl AsyncBuild for FailsTheSecondBuild {
    type State = FailsTheSecond;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(FailsTheSecond(self.0.clone())))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(FailsTheSecondBuild(gate), below.edge(), observer);
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let answered = send_item(&producer, Priority::Batch, 1, &log).await;
  let faulted = send_item(&producer, Priority::Batch, 2, &log).await;
  let withdrawn = send_item(&producer, Priority::Batch, 3, &log).await;
  withdrawn.let_go();
  gate_guard.open();
  settle().await;

  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(answered.outcome(), Some(Ok(1)));
  assert!(matches!(
    faulted.outcome(),
    Some(Err(Unanswered::Faulted(_)))
  ));
  assert_eq!(withdrawn.outcome(), Some(Err(Unanswered::Withdrawn)));
  counts_one_of_each(&report);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_dropped_team_is_detached() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(async_answer_build(), below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  drop(team);
  advance_secs(2).await;
  assert!(!observer.has_stopped());

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert!(!observer.has_stopped());

  drop(producer);
  advance_secs(2).await;
  assert!(observer.has_stopped());
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_live_batch_cap_is_read_at_the_next_take() {
  struct CapWork {
    hold_gate: AsyncGate,
    first_turn_gate: AsyncGate,
    sizes: Arc<Mutex<Vec<usize>>>,
  }
  impl AsyncWork for CapWork {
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
      let hold_gate = self.hold_gate.clone();
      let first_turn_gate = self.first_turn_gate.clone();
      let sizes = Arc::clone(&self.sizes);
      async move {
        if turn.items()[0].id == 0 {
          hold_gate.wait().await;
          let _ = turn.answer(0, 0);
          return Ok(());
        }
        let turn_num = {
          let mut sizes = lock(&sizes);
          sizes.push(turn.items().len());
          sizes.len()
        };
        if turn_num == 1 {
          first_turn_gate.wait().await;
        }
        for (at, item) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }
    }
  }
  struct CapBuild {
    hold_gate: AsyncGate,
    first_turn_gate: AsyncGate,
    sizes: Arc<Mutex<Vec<usize>>>,
  }
  impl AsyncBuild for CapBuild {
    type State = CapWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(CapWork {
        hold_gate: self.hold_gate.clone(),
        first_turn_gate: self.first_turn_gate.clone(),
        sizes: Arc::clone(&self.sizes),
      }))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let observer = EventLog::new();
  let hold_gate = AsyncGate::new();
  let mut hold_guard = OpenAsyncOnDrop::new(hold_gate.clone());
  let first_turn_gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(first_turn_gate.clone());
  let batch_sizes = Arc::new(Mutex::new(Vec::<usize>::new()));

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 4, 4, 16);
  let parts = Parts::new(
    CapBuild {
      hold_gate,
      first_turn_gate,
      sizes: Arc::clone(&batch_sizes),
    },
    below.edge(),
    observer,
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let _s0 = send_item(&producer, Priority::Interactive, 0, &log).await;
  settle().await;
  let mut stubs = Vec::new();
  for id in 1..=8u64 {
    stubs.push(send_item(&producer, Priority::Batch, id, &log).await);
  }
  hold_guard.open();
  settle().await;
  assert_eq!(*lock(&batch_sizes), [4]);

  producer
    .live()
    .set_batch(Priority::Batch, nz(1))
    .expect("cap <= ceiling succeeds");
  gate_guard.open();
  settle().await;

  assert_eq!(*lock(&batch_sizes), [4, 1, 1, 1, 1]);
  for (idx, stub) in stubs.iter().enumerate() {
    assert_eq!(stub.outcome(), Some(Ok((idx + 1) as u64)));
  }

  drop(producer);
  let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_cap_above_its_ceiling_is_refused() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 2, 4, 8);
  let parts = Parts::new(async_answer_build(), below.edge(), observer);
  let (team, producer) = pooled::tasks::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let live = producer.live();
  assert!(live.set_batch(Priority::Batch, nz(4)).is_ok());
  let above = live
    .set_batch(Priority::Batch, nz(5))
    .expect_err("cap 5 above ceiling 4 must be refused");
  assert_eq!(above, AboveCeiling::new(1, nz(5), nz(4)).unwrap());

  drop(producer);
  advance_secs(2).await;
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  drop(live);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_snapshot_reads_the_members_as_last_sampled() {
  struct SnapWork {
    who: Member,
    m0_gate: AsyncGate,
    m1_gate: AsyncGate,
  }
  impl AsyncWork for SnapWork {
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
      let who = self.who;
      let m0_gate = self.m0_gate.clone();
      let m1_gate = self.m1_gate.clone();
      async move {
        if turn.items()[0].id >= 100 {
          if who.index() == MemberIndex::new(0) {
            m0_gate.wait().await;
          } else {
            m1_gate.wait().await;
          }
        }
        for (at, item) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }
    }
  }
  struct SnapBuild {
    m0_gate: AsyncGate,
    m1_gate: AsyncGate,
  }
  impl AsyncBuild for SnapBuild {
    type State = SnapWork;
    type Error = &'static str;

    fn build(
      &self,
      who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(SnapWork {
        who,
        m0_gate: self.m0_gate.clone(),
        m1_gate: self.m1_gate.clone(),
      }))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let m0_gate = AsyncGate::new();
  let m1_gate = AsyncGate::new();
  let mut m0_guard = OpenAsyncOnDrop::new(m0_gate.clone());
  let mut m1_guard = OpenAsyncOnDrop::new(m1_gate.clone());

  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(SnapBuild { m0_gate, m1_gate }, below.edge(), observer);
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let snap = team.snapshot();
  assert_eq!(snap.phase(), Phase::Running);
  assert_eq!(snap.in_service(), 2);
  assert_eq!(snap.members().len(), 2);
  assert_eq!(snap.lanes().len(), 2);
  assert_eq!(snap.lanes()[0].name(), "interactive");
  assert_eq!(snap.lanes()[0].index(), 0);
  assert_eq!(snap.lanes()[1].name(), "batch");
  assert_eq!(snap.lanes()[1].index(), 1);
  assert_eq!(snap.lanes()[1].remaining(), 8);
  assert_eq!(snap.open_streams(), 0);
  assert_eq!(snap.unassigned(), 0);
  assert_eq!(snap.tombstones(), 0);
  assert_eq!(snap.tracked_keys(), 0);
  assert_eq!(snap.quarantined(), 0);
  assert_eq!(snap.suspects(), 0);

  // Occupy both members on setup items, queue 2 batch items, verify lane snapshot readings.
  let _s100 = send_item(&producer, Priority::Interactive, 100, &log).await;
  let _s101 = send_item(&producer, Priority::Interactive, 101, &log).await;
  settle().await;
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  let queued_snap = team.snapshot();
  assert_eq!(queued_snap.lanes()[1].queued(), 2);
  assert_eq!(queued_snap.lanes()[1].remaining(), 6);

  // Release member 0 so member 0 serves both batch items, then sample once.
  m0_guard.open();
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));

  team
    .live()
    .set_stall_timeout(Limit::After(Duration::from_secs(9)));
  assert_eq!(team.snapshot().stall_timeout().value(), Limit::Unlimited);
  advance_secs(1).await;
  let after = team.snapshot();
  assert_eq!(
    after.stall_timeout().value(),
    Limit::After(Duration::from_secs(9))
  );
  assert_eq!(after.stall_timeout().tier(), Tier::Live);
  assert_eq!(after.members()[0].state(), MemberState::Serving);
  assert_eq!(after.members()[0].generation(), Generation::new(0));
  assert_eq!(after.members()[0].turns(), 3);
  assert_eq!(after.members()[0].items(), 3);
  assert_eq!(after.members()[0].losses(), 0);
  assert_eq!(after.members()[0].consecutive_losses(), 0);
  assert_eq!(after.members()[0].activity(), Activity::Idle);
  assert!(after.members()[0].last_loss().is_none());

  m1_guard.open();
  drop(producer);
  advance_secs(2).await;
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
}

#[test]
#[cfg_attr(miri, ignore)]
fn task_a_supervisor_dropped_by_its_runtime_aborts_the_team() {
  struct DropTrackWork {
    hold_gate: AsyncGate,
    batch_calls: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
  }
  impl Drop for DropTrackWork {
    fn drop(&mut self) {
      self.drops.fetch_add(1, Ordering::SeqCst);
    }
  }
  impl AsyncWork for DropTrackWork {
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
      let hold_gate = self.hold_gate.clone();
      let batch_calls = Arc::clone(&self.batch_calls);
      async move {
        if turn.items()[0].id >= 100 {
          hold_gate.wait().await;
        } else {
          batch_calls.fetch_add(1, Ordering::SeqCst);
        }
        for (at, item) in turn.items().iter().enumerate() {
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }
    }
  }
  struct DropTrackBuild {
    hold_gate: AsyncGate,
    batch_calls: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
  }
  impl AsyncBuild for DropTrackBuild {
    type State = DropTrackWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(DropTrackWork {
        hold_gate: self.hold_gate.clone(),
        batch_calls: Arc::clone(&self.batch_calls),
        drops: Arc::clone(&self.drops),
      }))
    }
  }

  let rt = tokio::runtime::Builder::new_current_thread()
    .enable_time()
    .start_paused(true)
    .build()
    .expect("build runtime");
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let hold_gate = AsyncGate::new();
  let mut hold_guard = OpenAsyncOnDrop::new(hold_gate.clone());
  let batch_calls = Arc::new(AtomicUsize::new(0));
  let state_drops = Arc::new(AtomicUsize::new(0));

  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(
    DropTrackBuild {
      hold_gate,
      batch_calls: Arc::clone(&batch_calls),
      drops: Arc::clone(&state_drops),
    },
    below.edge(),
    observer,
  );

  let (team, producer, stub) = rt.block_on(async {
    let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;
    let _s100 = send_item(&producer, Priority::Interactive, 100, &log).await;
    let _s101 = send_item(&producer, Priority::Interactive, 101, &log).await;
    settle().await;
    let stub = send_item(&producer, Priority::Batch, 1, &log).await;
    (team, producer, stub)
  });

  drop(rt);
  hold_guard.open();

  assert!(matches!(
    producer.try_reserve(Priority::Batch),
    Err(TryRefused::Refused(Refused::Stopped(Stopping::Aborting)))
  ));
  assert_eq!(state_drops.load(Ordering::SeqCst), 2);
  assert_eq!(batch_calls.load(Ordering::SeqCst), 0);
  assert_eq!(stub.outcome(), Some(Err(Unanswered::Dropped)));

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::ZERO))));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(stop.as_mut().poll(&mut cx).is_ready());
  drop(producer);
}

#[test]
#[cfg_attr(miri, ignore)]
fn task_a_flush_after_a_mark_that_hangs_blames_nobody() {
  struct FlushHangWork {
    hold_gate: AsyncGate,
    below: Below<(u64, u64)>,
    sync_gate: SyncGate,
  }
  impl AsyncWork for FlushHangWork {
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
      let hold_gate = self.hold_gate.clone();
      let below = self.below.clone();
      let sync_gate = self.sync_gate.clone();
      async move {
        if turn.items()[0].id == 0 {
          hold_gate.wait().await;
          let _ = turn.answer(0, 0);
          return Ok(());
        }
        assert_eq!(turn.items().len(), 2);
        let id0 = turn.items()[0].id;
        let id1 = turn.items()[1].id;
        below.on_flush(move || {
          sync_gate.wait();
        });
        // Answering item 0 tells its `settled` mark and runs one poll of `poll_flush`, which
        // blocks Worker A on `sync_gate` while item 1 stays untouched in hand.
        let _ = turn.answer(0, id0);
        let _ = turn.answer(1, id1);
        Ok(())
      }
    }
  }
  struct FlushHangBuild {
    hold_gate: AsyncGate,
    below: Below<(u64, u64)>,
    sync_gate: SyncGate,
  }
  impl AsyncBuild for FlushHangBuild {
    type State = FlushHangWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(FlushHangWork {
        hold_gate: self.hold_gate.clone(),
        below: self.below.clone(),
        sync_gate: self.sync_gate.clone(),
      }))
    }
  }

  let rt = tokio::runtime::Builder::new_multi_thread()
    .worker_threads(2)
    .enable_time()
    .build()
    .expect("build 2-worker runtime");
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let hold_gate = AsyncGate::new();
  let mut hold_guard = OpenAsyncOnDrop::new(hold_gate.clone());
  let sync_gate = SyncGate::new();
  let mut sync_guard = OpenSyncOnDrop::new(sync_gate.clone());

  let team = team_opts(
    1,
    Limit::After(Duration::from_millis(400)),
    Limit::Unlimited,
  )
  .with_sample_period(Duration::from_millis(100));
  let resolved = resolve_opts(team, 2, 2, 8);
  let parts = Parts::new(
    FlushHangBuild {
      hold_gate,
      below: below.clone(),
      sync_gate,
    },
    below.edge(),
    observer.clone(),
  );

  rt.block_on(async {
    let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();

    let _s0 = send_item(&producer, Priority::Interactive, 0, &log).await;
    wait_until(
      || team.snapshot().lanes()[0].queued() == 0,
      "member 0 took setup item 0",
    );
    let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    hold_guard.open();

    wait_until(
      || s1.outcome().is_some() && s2.outcome().is_some(),
      "hung flush after mark fenced at stall timeout",
    );
    assert_eq!(s1.outcome(), Some(Ok(1)));
    match s2.outcome() {
      Some(Err(Unanswered::Displaced(Displacement::Lost(loss)))) => {
        assert_eq!(loss.kind(), LossKind::Stalled);
      }
      other => {
        panic!("hung flush under Emitting must displace item 2 (never blame), got {other:?}");
      }
    }

    sync_guard.open();
    drop(producer);
    let _ = team
      .shutdown(Shutdown::Abort(Grace::after(Duration::ZERO)))
      .await;
  });
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_is_given_up_reads_what_the_team_settled() {
  type ObservedFlags = Arc<Mutex<Option<([bool; 3], [bool; 3])>>>;

  struct GivenUpWork {
    hold_gate: AsyncGate,
    observed: ObservedFlags,
  }
  impl AsyncWork for GivenUpWork {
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
      let hold_gate = self.hold_gate.clone();
      let observed = Arc::clone(&self.observed);
      async move {
        if turn.items()[0].id == 0 {
          hold_gate.wait().await;
          let _ = turn.answer(0, 0);
          return Ok(());
        }
        assert_eq!(turn.items().len(), 3);
        let id0 = turn.items()[0].id;
        let id1 = turn.items()[1].id;
        assert!(turn.answer(0, id0).is_ok());
        let second = turn.emit(1, (id1, 0)).await;
        assert!(
          matches!(second, Err(EmitError::Stopping((o, 0))) if o == id1),
          "expected Stopping(({id1}, 0)), got {second:?}"
        );
        let given_up = [
          turn.is_given_up(0),
          turn.is_given_up(1),
          turn.is_given_up(2),
        ];
        let answered = [
          turn.is_answered(0),
          turn.is_answered(1),
          turn.is_answered(2),
        ];
        *lock(&observed) = Some((given_up, answered));
        Ok(())
      }
    }
  }
  struct GivenUpBuild {
    hold_gate: AsyncGate,
    observed: ObservedFlags,
  }
  impl AsyncBuild for GivenUpBuild {
    type State = GivenUpWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(GivenUpWork {
        hold_gate: self.hold_gate.clone(),
        observed: Arc::clone(&self.observed),
      }))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(0, &log);
  let observer = EventLog::new();
  let hold_gate = AsyncGate::new();
  let mut hold_guard = OpenAsyncOnDrop::new(hold_gate.clone());
  let observed = Arc::new(Mutex::new(None::<([bool; 3], [bool; 3])>));

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 3, 3, 8);
  let parts = Parts::new(
    GivenUpBuild {
      hold_gate,
      observed: Arc::clone(&observed),
    },
    below.edge(),
    observer,
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let _s0 = send_item(&producer, Priority::Interactive, 0, &log).await;
  settle().await;
  let _ = send_item(&producer, Priority::Batch, 1, &log).await;
  let _ = send_item(&producer, Priority::Batch, 2, &log).await;
  let _ = send_item(&producer, Priority::Batch, 3, &log).await;
  hold_guard.open();
  settle().await;

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(5)))));
  let _ = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await;
  advance_secs(2).await;
  let report = stop.await;
  assert_eq!(report.detached(), 0);

  let (given_up, answered) = lock(&observed).expect("body inspected turn flags");
  assert_eq!(given_up, [false, true, false]);
  assert_eq!(answered, [true, true, false]);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_dead_downstream_is_named() {
  struct DeadDownstreamWork(AsyncGate);
  impl AsyncWork for DeadDownstreamWork {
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
      let hold_gate = self.0.clone();
      async move {
        if turn.items()[0].id == 100 {
          hold_gate.wait().await;
          let _ = turn.answer(0, 100);
          return Ok(());
        }
        let ids: Vec<u64> = turn.items().iter().map(|item| item.id).collect();
        for (at, id) in ids.into_iter().enumerate() {
          let _ = turn.emit(at, (id, 0)).await;
          let _ = turn.answer(at, id);
        }
        Ok(())
      }
    }
  }
  struct DeadDownstreamBuild(AsyncGate);
  impl AsyncBuild for DeadDownstreamBuild {
    type State = DeadDownstreamWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(DeadDownstreamWork(self.0.clone())))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let hold_gate = AsyncGate::new();
  let mut hold_guard = OpenAsyncOnDrop::new(hold_gate.clone());

  let team = team_opts(1, Limit::Unlimited, Limit::Unlimited).with_restart_limit(3);
  let resolved = resolve_opts(team, 1, 1, 8);
  let downstream = ControlledDownstream::panic_every_send(below.edge());
  let parts = Parts::new(DeadDownstreamBuild(hold_gate), downstream, observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(1).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  advance_secs(1).await;
  let s3 = send_item(&producer, Priority::Batch, 3, &log).await;
  settle().await;

  let _s100 = send_item(&producer, Priority::Interactive, 100, &log).await;
  settle().await;
  let s4 = send_item(&producer, Priority::Batch, 4, &log).await;
  advance_secs(1).await;

  for stub in [&s1, &s2, &s3] {
    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
    );
  }
  let death = observer
    .died()
    .expect("observer must hear Event::Died within one sample period");
  assert_eq!(death.cause(), &DeathCause::Downstream);
  assert_eq!(death.member(), member(0, 0));
  assert_eq!(s4.outcome(), Some(Err(Unanswered::Stranded(death.clone()))));
  assert!(matches!(
    producer.try_reserve(Priority::Batch),
    Err(TryRefused::Refused(Refused::Stranded(ref d))) if d == &death
  ));
  assert!(observer.losses().is_empty());
  assert_eq!(
    team.snapshot().members()[0].generation(),
    Generation::new(0)
  );

  hold_guard.open();
  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
}

#[test]
#[cfg_attr(miri, ignore)]
fn task_the_node_below_sees_the_end_after_every_act() {
  struct EmitAndAnswerWork;
  impl AsyncWork for EmitAndAnswerWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let ids: Vec<u64> = turn.items().iter().map(|item| item.id).collect();
      for (at, id) in ids.into_iter().enumerate() {
        let _ = turn.emit(at, (id, 0)).await;
        let _ = turn.answer(at, id);
      }
      Ok(())
    }
  }
  struct EmitAndAnswerBuild;
  impl AsyncBuild for EmitAndAnswerBuild {
    type State = EmitAndAnswerWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(EmitAndAnswerWork))
    }
  }

  let rt = tokio::runtime::Builder::new_multi_thread()
    .worker_threads(2)
    .enable_time()
    .build()
    .expect("build 2-worker runtime");
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(4, &log);
  let observer = EventLog::new();
  let send_gate = SyncGate::new();
  let mut send_guard = OpenSyncOnDrop::new(send_gate.clone());
  let entered_send = Arc::new(AtomicBool::new(false));

  let team =
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(100));
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(EmitAndAnswerBuild, below.edge(), observer);

  rt.block_on(async {
    let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();

    let entered_b = Arc::clone(&entered_send);
    let gate_b = send_gate.clone();
    below.on_send(move || {
      entered_b.store(true, Ordering::SeqCst);
      gate_b.wait();
    });

    let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    wait_until(
      || entered_send.load(Ordering::SeqCst),
      "member 0 entered Downstream::send",
    );

    let report = team
      .shutdown(Shutdown::Abort(Grace::after(Duration::ZERO)))
      .await;
    assert_eq!(report.detached(), 0);
    assert_eq!(
      s1.outcome(),
      Some(Err(Unanswered::Stopped(Stopping::Aborting)))
    );

    wait_until_async(
      || below.clones() == 1,
      "only in-flight member clone remains",
    )
    .await;
    assert!(!below.ended());

    send_guard.open();
    wait_until_async(
      || below.ended(),
      "node below saw producer end after in-flight send returned",
    )
    .await;

    assert_eq!(below.clones(), 0);
    let entries = log.entries();
    assert!(
      entries
        .iter()
        .any(|e| matches!(e, Entry::Sent(f) if f.origin == 1)),
      "log must contain item 1's output: {entries:?}"
    );
    assert!(
      !entries
        .iter()
        .any(|e| matches!(e, Entry::Mark(Mark::Settled(_), f) if f.origin == 1)),
      "withheld mark whose act returned after finish must not be told: {entries:?}"
    );
    drop(producer);
  });
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_member_whose_downstream_panicked_serves_on_through_a_fresh_clone() {
  struct EmitAndAnswerWork;
  impl AsyncWork for EmitAndAnswerWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let ids: Vec<u64> = turn.items().iter().map(|item| item.id).collect();
      for (at, id) in ids.into_iter().enumerate() {
        let _ = turn.emit(at, (id, 0)).await;
        let _ = turn.answer(at, id);
      }
      Ok(())
    }
  }
  struct CountBuild(Arc<AtomicUsize>);
  impl AsyncBuild for CountBuild {
    type State = EmitAndAnswerWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      self.0.fetch_add(1, Ordering::SeqCst);
      ready(Ok(EmitAndAnswerWork))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let builds = Arc::new(AtomicUsize::new(0));

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(CountBuild(Arc::clone(&builds)), below.edge(), observer);
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let made_before = below.clones_made();
  let dropped_before = below.clones_dropped();
  assert_eq!(builds.load(Ordering::SeqCst), 1);

  below.panic_next_send();
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );

  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  advance_secs(2).await;

  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert!(below.sent().iter().any(|&(_, (item, _))| item == 2));
  assert_eq!(
    team.snapshot().members()[0].generation(),
    Generation::new(0)
  );
  assert_eq!(builds.load(Ordering::SeqCst), 1);
  assert_eq!(below.clones_dropped(), dropped_before + 1);
  assert_eq!(below.clones_made(), made_before + 1);

  drop(producer);
  let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_member_spawn_panic_does_not_unwind_the_supervisor() {
  use agnostic_lite::{AsyncSpawner, LocalRuntimeLite, RuntimeLite, Yielder};

  static SPAWN_COUNT: AtomicUsize = AtomicUsize::new(0);
  static PANIC_AT: AtomicUsize = AtomicUsize::new(usize::MAX);

  #[derive(Debug, Clone, Copy, Default)]
  struct PanicOnSpawnSpawner;

  impl Yielder for PanicOnSpawnSpawner {
    async fn yield_now() {
      tokio::task::yield_now().await;
    }

    async fn yield_now_local() {
      tokio::task::yield_now().await;
    }
  }

  impl AsyncSpawner for PanicOnSpawnSpawner {
    type JoinHandle<O>
      = <<TokioRuntime as RuntimeLite>::Spawner as AsyncSpawner>::JoinHandle<O>
    where
      O: Send + 'static;

    fn spawn<F>(future: F) -> Self::JoinHandle<F::Output>
    where
      F::Output: Send + 'static,
      F: Future + Send + 'static,
    {
      let seq = SPAWN_COUNT.fetch_add(1, Ordering::SeqCst);
      if seq == PANIC_AT.load(Ordering::SeqCst) {
        panic!("spawn rejected by runtime");
      }
      <<TokioRuntime as RuntimeLite>::Spawner as AsyncSpawner>::spawn(future)
    }
  }

  #[derive(Debug, Clone, Copy, Default)]
  struct PanicOnSpawnRuntime;

  impl LocalRuntimeLite for PanicOnSpawnRuntime {
    type LocalSpawner = <TokioRuntime as LocalRuntimeLite>::LocalSpawner;
    type BlockingSpawner = <TokioRuntime as LocalRuntimeLite>::BlockingSpawner;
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
      "panic-on-spawn"
    }

    fn fqname() -> &'static str {
      "panic-on-spawn"
    }

    fn block_on<F: Future>(f: F) -> F::Output {
      <TokioRuntime as LocalRuntimeLite>::block_on(f)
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

    fn delay_local<F: Future>(duration: Duration, fut: F) -> Self::LocalDelay<F> {
      <TokioRuntime as LocalRuntimeLite>::delay_local(duration, fut)
    }

    fn delay_local_at<F: Future>(deadline: Self::Instant, fut: F) -> Self::LocalDelay<F> {
      <TokioRuntime as LocalRuntimeLite>::delay_local_at(deadline, fut)
    }

    fn timeout_local<F: Future>(duration: Duration, future: F) -> Self::LocalTimeout<F> {
      <TokioRuntime as LocalRuntimeLite>::timeout_local(duration, future)
    }

    fn timeout_local_at<F: Future>(deadline: Self::Instant, future: F) -> Self::LocalTimeout<F> {
      <TokioRuntime as LocalRuntimeLite>::timeout_local_at(deadline, future)
    }
  }

  impl RuntimeLite for PanicOnSpawnRuntime {
    type Spawner = PanicOnSpawnSpawner;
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

    fn delay<F: Future + Send>(duration: Duration, fut: F) -> Self::Delay<F> {
      <TokioRuntime as RuntimeLite>::delay(duration, fut)
    }

    fn delay_at<F: Future + Send>(deadline: Self::Instant, fut: F) -> Self::Delay<F> {
      <TokioRuntime as RuntimeLite>::delay_at(deadline, fut)
    }

    fn timeout<F: Future + Send>(duration: Duration, fut: F) -> Self::Timeout<F> {
      <TokioRuntime as RuntimeLite>::timeout(duration, fut)
    }

    fn timeout_at<F: Future + Send>(deadline: Self::Instant, future: F) -> Self::Timeout<F> {
      <TokioRuntime as RuntimeLite>::timeout_at(deadline, future)
    }
  }

  // Part 1: panicking while spawning member 1 during launch refuses the launch for member 1
  // cleanly instead of unwinding the supervisor.
  SPAWN_COUNT.store(0, Ordering::SeqCst);
  // Spawn 0 is the supervisor task; spawn 1 is member 0; spawn 2 is member 1.
  PANIC_AT.store(2, Ordering::SeqCst);

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(async_answer_build(), below.edge(), observer.clone());

  let err = pooled::tasks::<_, _, Ticket, _, _, _>(PanicOnSpawnRuntime, resolved, parts)
    .await
    .expect_err("panicking member spawn must refuse launch");
  match err.cause() {
    LaunchFailure::Member(failure) => {
      assert_eq!(failure.member(), MemberIndex::new(1));
      match failure.cause() {
        BuildFailure::Thread(io_err) => {
          assert!(
            io_err.to_string().contains("spawn rejected by runtime"),
            "unexpected error text: {io_err}"
          );
        }
        other => panic!("expected BuildFailure::Thread, got {other:?}"),
      }
    }
    other => panic!("expected LaunchFailure::Member, got {other:?}"),
  }
  settle().await;
  assert!(observer.has_stopped());

  // Part 2: panicking while spawning a rebuild reports LossKind::Crashed for that task member
  // while the sibling member keeps serving.
  struct FatalOnceWork {
    member: Member,
    tripped: Arc<AtomicBool>,
  }
  impl AsyncWork for FatalOnceWork {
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
      let member = self.member;
      let tripped = Arc::clone(&self.tripped);
      async move {
        let id = turn.items()[0].id;
        let _ = turn.answer(0, id);
        if member.generation().is_first() && id == 1 && !tripped.swap(true, Ordering::SeqCst) {
          return Err(Fault::Fatal("rebuild after item 1"));
        }
        Ok(())
      }
    }
  }
  struct FatalOnceBuild(Arc<AtomicBool>);
  impl AsyncBuild for FatalOnceBuild {
    type State = FatalOnceWork;
    type Error = &'static str;

    fn build(
      &self,
      who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(FatalOnceWork {
        member: who,
        tripped: Arc::clone(&self.0),
      }))
    }
  }

  SPAWN_COUNT.store(0, Ordering::SeqCst);
  PANIC_AT.store(usize::MAX, Ordering::SeqCst);

  let log2 = Log::default();
  let below2 = Below::<(u64, u64)>::new(8, &log2);
  let observer2 = EventLog::new();
  let team = team_opts(2, Limit::Unlimited, Limit::Unlimited)
    .with_backoff(Duration::ZERO)
    .with_restart_limit(5);
  let resolved2 = resolve_opts(team, 1, 1, 8);
  let parts2 = Parts::new(
    FatalOnceBuild(Arc::new(AtomicBool::new(false))),
    below2.edge(),
    observer2.clone(),
  );
  let (team, producer) = pooled::tasks(PanicOnSpawnRuntime, resolved2, parts2)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  // Fail the next spawn (gen 1 rebuild of the member that declared fatal loss).
  let next_spawn = SPAWN_COUNT.load(Ordering::SeqCst);
  PANIC_AT.store(next_spawn, Ordering::SeqCst);

  let s1 = send_item(&producer, Priority::Batch, 1, &log2).await;
  advance_secs(1).await;
  settle().await;

  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert!(!observer2.has_stopped(), "supervisor must stay alive");
  assert!(
    observer2
      .losses()
      .iter()
      .any(|report| report.loss().kind() == LossKind::Crashed),
    "rebuild spawn panic must be reported as LossKind::Crashed: {:?}",
    observer2.losses()
  );

  // Subsequent work is still served cleanly.
  let s2 = send_item(&producer, Priority::Batch, 2, &log2).await;
  advance_secs(2).await;
  settle().await;
  assert_eq!(s2.outcome(), Some(Ok(2)));

  PANIC_AT.store(usize::MAX, Ordering::SeqCst);
  drop(producer);
  let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert!(observer2.has_stopped());
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_pending_async_call_bounds_panic_payload_retention() {
  use crate::{Downstream, DownstreamClosed, Parent};

  struct LivePayload(Arc<AtomicUsize>);
  impl Drop for LivePayload {
    fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::SeqCst);
    }
  }

  #[derive(Clone)]
  struct PanickingFlushDownstream {
    live_payloads: Arc<AtomicUsize>,
    panic_flushes: Arc<AtomicBool>,
  }

  impl Downstream<u64, (u64, u64)> for PanickingFlushDownstream {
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
      output: (u64, u64),
    ) -> Result<(), DownstreamClosed<(u64, u64)>> {
      let _ = output;
      Ok(())
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
      if self.panic_flushes.load(Ordering::SeqCst) {
        self.live_payloads.fetch_add(1, Ordering::SeqCst);
        std::panic::panic_any(LivePayload(Arc::clone(&self.live_payloads)));
      }
      Poll::Ready(())
    }

    fn settled(&mut self, _parent: Parent<'_, u64>, _fate: Fate) {}
  }

  struct YieldEmitWork {
    emitted_all: Arc<AtomicBool>,
    release_gate: AsyncGate,
  }
  impl AsyncWork for YieldEmitWork {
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
      let emitted_all = Arc::clone(&self.emitted_all);
      let release_gate = self.release_gate.clone();
      async move {
        let id = turn.items()[0].id;
        for seq in 0..20u64 {
          let _ = turn.emit(0, (id, seq)).await;
          tokio::task::yield_now().await;
        }
        emitted_all.store(true, Ordering::SeqCst);
        release_gate.wait().await;
        let _ = turn.answer(0, id);
        Ok(())
      }
    }
  }
  struct YieldEmitBuild {
    emitted_all: Arc<AtomicBool>,
    release_gate: AsyncGate,
  }
  impl AsyncBuild for YieldEmitBuild {
    type State = YieldEmitWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(YieldEmitWork {
        emitted_all: Arc::clone(&self.emitted_all),
        release_gate: self.release_gate.clone(),
      }))
    }
  }

  let log = Log::default();
  let observer = EventLog::new();
  let live_payloads = Arc::new(AtomicUsize::new(0));
  let panic_flushes = Arc::new(AtomicBool::new(false));
  let emitted_all = Arc::new(AtomicBool::new(false));
  let release_gate = AsyncGate::new();
  let mut release_guard = OpenAsyncOnDrop::new(release_gate.clone());

  let downstream = PanickingFlushDownstream {
    live_payloads: Arc::clone(&live_payloads),
    panic_flushes: Arc::clone(&panic_flushes),
  };
  let team = team_opts(1, Limit::Unlimited, Limit::Unlimited).with_restart_limit(3);
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(
    YieldEmitBuild {
      emitted_all: Arc::clone(&emitted_all),
      release_gate,
    },
    downstream,
    observer.clone(),
  );

  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;
  panic_flushes.store(true, Ordering::SeqCst);

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  wait_until_async(
    || emitted_all.load(Ordering::SeqCst),
    "async body completed 20 emitting yields while still pending",
  )
  .await;

  // Before the async call returns, all 20 poll_flush panics must already have been forwarded and
  // their payloads released.
  assert_eq!(s1.outcome(), None, "call is still pending on release_gate");
  let flush_panics = observer
    .callback_panics()
    .iter()
    .filter(|&&kind| kind == CallbackKind::PollFlush)
    .count();
  assert_eq!(
    flush_panics, 20,
    "observer must hear every PollFlush panic before the async call finishes"
  );
  assert_eq!(
    live_payloads.load(Ordering::SeqCst),
    0,
    "caught panic payloads must not accumulate while an async call remains pending"
  );

  panic_flushes.store(false, Ordering::SeqCst);
  release_guard.open();
  wait_until_async(|| s1.outcome().is_some(), "item 1 answered after release").await;
  assert_eq!(s1.outcome(), Some(Ok(1)));

  drop(producer);
  let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_stop_waits_for_no_member_that_lost_its_downstream() {
  /// Emits once for its item, and answers it.
  struct EmitWork;
  impl AsyncWork for EmitWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      let _ = turn.emit(0, (id, 0)).await;
      let _ = turn.answer(0, id);
      Ok(())
    }
  }
  struct EmitBuild;
  impl AsyncBuild for EmitBuild {
    type State = EmitWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(EmitWork))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(EmitBuild, below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  // Its send below panics, so the member lets its clone go, and parks for a fresh one.
  below.panic_next_send();
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert_eq!(
    s1.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Undelivered)))
  );

  // The sample that reads the stop makes that clone too, which panics: the member's cells close
  // under it, and it ends. The grace never does.
  below.panic_all_clones(true);
  let report = tokio::time::timeout(
    Duration::from_secs(30),
    team.shutdown(Shutdown::Abort(Grace::after(Duration::MAX))),
  )
  .await
  .expect("the stop waits for no member that has ended");
  assert_eq!(report.detached(), 0);
  assert!(observer.callback_panics().contains(&CallbackKind::Clone));
}

#[test]
#[cfg_attr(miri, ignore)]
fn task_a_cancel_waits_for_no_blocking_thread() {
  /// Item 1 parks its call for good; any other item is answered.
  struct ParkFirstWork;
  impl AsyncWork for ParkFirstWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      if id == 1 {
        core::future::pending::<()>().await;
      }
      let _ = turn.answer(0, id);
      Ok(())
    }
  }
  struct ParkFirstBuild;
  impl AsyncBuild for ParkFirstBuild {
    type State = ParkFirstWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(ParkFirstWork))
    }
  }

  let rt = tokio::runtime::Builder::new_current_thread()
    .enable_time()
    .start_paused(true)
    .max_blocking_threads(1)
    .build()
    .expect("build a runtime of one blocking thread");
  rt.block_on(async {
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let team = team_opts(1, Limit::After(Duration::from_secs(3)), Limit::Unlimited)
      .with_backoff(Duration::ZERO);
    let resolved = resolve_opts(team, 1, 1, 8);
    let parts = Parts::new(ParkFirstBuild, below.edge(), observer.clone());
    let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;

    // The one blocking thread is held: whatever is handed to the pool from here on waits.
    let gate = SyncGate::new();
    let mut held_guard = OpenSyncOnDrop::new(gate.clone());
    let entered = Arc::new(AtomicBool::new(false));
    let held = tokio::task::spawn_blocking({
      let entered = Arc::clone(&entered);
      move || {
        entered.store(true, Ordering::SeqCst);
        gate.wait();
      }
    });
    wait_until(
      || entered.load(Ordering::SeqCst),
      "the blocking thread is held",
    );

    // Item 1's member is fenced and cancelled at its stall timeout, and its place is built again.
    let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    advance_secs(6).await;
    assert!(
      matches!(s1.outcome(), Some(Err(Unanswered::Blamed(_)))),
      "item 1 stalled its member: {:?}",
      s1.outcome()
    );
    let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    advance_secs(6).await;
    assert_eq!(s2.outcome(), Some(Ok(2)), "the cancel waited for the pool");
    assert!(observer.out_of_service().is_empty());
    assert!(observer.died().is_none());

    held_guard.open();
    held.await.expect("the held thread returns");
    drop(producer);
    let _ = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  });
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_supervisor_submission_or_detach_panic_refuses_launch() {
  use core::pin::Pin;

  use agnostic_lite::{AsyncSpawner, JoinHandle, LocalRuntimeLite, RuntimeLite, Yielder};

  static MODE: AtomicUsize = AtomicUsize::new(0);
  // 0 = normal, 1 = panic on spawn 0, 2 = panic on detach of spawn 0
  static SPAWN_SEQ: AtomicUsize = AtomicUsize::new(0);

  struct FlakyHandle<O> {
    inner: tokio::task::JoinHandle<O>,
    panic_on_detach: bool,
  }

  impl<O> Future for FlakyHandle<O> {
    type Output = Result<O, tokio::task::JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
      Pin::new(&mut self.inner).poll(cx)
    }
  }

  impl<O: Send + 'static> JoinHandle<O> for FlakyHandle<O> {
    type JoinError = tokio::task::JoinError;

    fn abort(self) {
      self.inner.abort();
    }

    fn detach(self) {
      if self.panic_on_detach {
        panic!("detach rejected by runtime");
      }
      drop(self.inner);
    }
  }

  #[derive(Debug, Clone, Copy, Default)]
  struct FlakySupervisorSpawner;

  impl Yielder for FlakySupervisorSpawner {
    async fn yield_now() {
      tokio::task::yield_now().await;
    }

    async fn yield_now_local() {
      tokio::task::yield_now().await;
    }
  }

  impl AsyncSpawner for FlakySupervisorSpawner {
    type JoinHandle<O>
      = FlakyHandle<O>
    where
      O: Send + 'static;

    fn spawn<F>(future: F) -> Self::JoinHandle<F::Output>
    where
      F::Output: Send + 'static,
      F: Future + Send + 'static,
    {
      let seq = SPAWN_SEQ.fetch_add(1, Ordering::SeqCst);
      let mode = MODE.load(Ordering::SeqCst);
      if seq == 0 && mode == 1 {
        panic!("supervisor spawn rejected");
      }
      FlakyHandle {
        inner: tokio::task::spawn(future),
        panic_on_detach: seq == 0 && mode == 2,
      }
    }
  }

  #[derive(Debug, Clone, Copy, Default)]
  struct FlakySupervisorRuntime;

  impl LocalRuntimeLite for FlakySupervisorRuntime {
    type LocalSpawner = <TokioRuntime as LocalRuntimeLite>::LocalSpawner;
    type BlockingSpawner = <TokioRuntime as LocalRuntimeLite>::BlockingSpawner;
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
      "flaky-supervisor"
    }

    fn fqname() -> &'static str {
      "flaky-supervisor"
    }

    fn block_on<F: Future>(f: F) -> F::Output {
      <TokioRuntime as LocalRuntimeLite>::block_on(f)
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

    fn delay_local<F: Future>(duration: Duration, fut: F) -> Self::LocalDelay<F> {
      <TokioRuntime as LocalRuntimeLite>::delay_local(duration, fut)
    }

    fn delay_local_at<F: Future>(deadline: Self::Instant, fut: F) -> Self::LocalDelay<F> {
      <TokioRuntime as LocalRuntimeLite>::delay_local_at(deadline, fut)
    }

    fn timeout_local<F: Future>(duration: Duration, future: F) -> Self::LocalTimeout<F> {
      <TokioRuntime as LocalRuntimeLite>::timeout_local(duration, future)
    }

    fn timeout_local_at<F: Future>(deadline: Self::Instant, future: F) -> Self::LocalTimeout<F> {
      <TokioRuntime as LocalRuntimeLite>::timeout_local_at(deadline, future)
    }
  }

  impl RuntimeLite for FlakySupervisorRuntime {
    type Spawner = FlakySupervisorSpawner;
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

    fn delay<F: Future + Send>(duration: Duration, fut: F) -> Self::Delay<F> {
      <TokioRuntime as RuntimeLite>::delay(duration, fut)
    }

    fn delay_at<F: Future + Send>(deadline: Self::Instant, fut: F) -> Self::Delay<F> {
      <TokioRuntime as RuntimeLite>::delay_at(deadline, fut)
    }

    fn timeout<F: Future + Send>(duration: Duration, fut: F) -> Self::Timeout<F> {
      <TokioRuntime as RuntimeLite>::timeout(duration, fut)
    }

    fn timeout_at<F: Future + Send>(deadline: Self::Instant, future: F) -> Self::Timeout<F> {
      <TokioRuntime as RuntimeLite>::timeout_at(deadline, future)
    }
  }

  // Case 1: supervisor submission panics -> returns typed
  // LaunchFailure::Member(BuildFailure::Thread).
  MODE.store(1, Ordering::SeqCst);
  SPAWN_SEQ.store(0, Ordering::SeqCst);
  let log1 = Log::default();
  let below1 = Below::<(u64, u64)>::new(8, &log1);
  let observer1 = EventLog::new();
  let resolved1 = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts1 = Parts::new(async_answer_build(), below1.edge(), observer1);
  let err1 = pooled::tasks::<_, _, Ticket, _, _, _>(FlakySupervisorRuntime, resolved1, parts1)
    .await
    .expect_err("panicking supervisor spawn must refuse launch");
  assert!(matches!(
    err1.cause(),
    LaunchFailure::Member(f) if f.member() == MemberIndex::new(0) && matches!(f.cause(), BuildFailure::Thread(_))
  ));

  // Case 2: supervisor detach panics after spawn -> returns typed failure and LaunchGuard aborts
  // the running supervisor cleanly.
  MODE.store(2, Ordering::SeqCst);
  SPAWN_SEQ.store(0, Ordering::SeqCst);
  let log2 = Log::default();
  let below2 = Below::<(u64, u64)>::new(8, &log2);
  let observer2 = EventLog::new();
  let resolved2 = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts2 = Parts::new(async_answer_build(), below2.edge(), observer2.clone());
  let err2 = pooled::tasks::<_, _, Ticket, _, _, _>(FlakySupervisorRuntime, resolved2, parts2)
    .await
    .expect_err("panicking supervisor detach must refuse launch");
  assert!(matches!(
    err2.cause(),
    LaunchFailure::Member(f) if f.member() == MemberIndex::new(0) && matches!(f.cause(), BuildFailure::Thread(_))
  ));
  advance_secs(2).await;
  assert!(
    observer2.has_stopped(),
    "LaunchGuard must abort the running supervisor when detach panics"
  );

  MODE.store(0, Ordering::SeqCst);
}

#[derive(Clone, Copy)]
struct SlowSvc;

impl Service for SlowSvc {
  type Request = u64;
  type Response = u64;
  type Error = &'static str;
  type Fault = &'static str;
  type Lane = Priority;
}

struct GatedSvcBuild {
  entered: Arc<AtomicBool>,
  gate: SyncGate,
  add: u64,
}

struct GatedSvcWork {
  entered: Arc<AtomicBool>,
  gate: SyncGate,
  add: u64,
}

impl crate::Build for GatedSvcBuild {
  type State = GatedSvcWork;
  type Error = core::convert::Infallible;

  fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Ok(GatedSvcWork {
      entered: Arc::clone(&self.entered),
      gate: self.gate.clone(),
      add: self.add,
    })
  }
}

impl crate::Work for GatedSvcWork {
  type Item = u64;
  type Output = core::convert::Infallible;
  type Answer = Result<u64, &'static str>;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    turn: &mut crate::Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    for (at, &req) in turn.items().iter().enumerate() {
      self.entered.store(true, Ordering::SeqCst);
      self.gate.wait();
      let _ = turn.answer(at, Ok(req.saturating_add(self.add)));
    }
    Ok(())
  }
}

struct SlowCallerBuild;
struct SlowCallerWork;

impl crate::Build for SlowCallerBuild {
  type State = SlowCallerWork;
  type Error = core::convert::Infallible;

  fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Ok(SlowCallerWork)
  }
}

impl Calls<SlowSvc> for SlowCallerWork {}

impl crate::Work for SlowCallerWork {
  type Item = Item;
  type Output = (u64, u64);
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    turn: &mut crate::Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    for (at, item) in turn.items().iter().enumerate() {
      let id = item.id;
      let resp = turn
        .request(SlowSvc, Priority::Batch, id)
        .expect("service answers");
      let _ = turn.answer(at, id.saturating_add(resp));
    }
    Ok(())
  }
}

struct AsyncSlowCallerBuild;
struct AsyncSlowCallerWork;

impl AsyncBuild for AsyncSlowCallerBuild {
  type State = AsyncSlowCallerWork;
  type Error = core::convert::Infallible;

  fn build(
    &self,
    _: Member,
  ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
    ready(Ok(AsyncSlowCallerWork))
  }
}

impl Calls<SlowSvc> for AsyncSlowCallerWork {}

impl AsyncWork for AsyncSlowCallerWork {
  type Item = Item;
  type Output = (u64, u64);
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  async fn work(
    &mut self,
    _: &mut (),
    turn: &mut AsyncTurn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    let ids: Vec<u64> = turn.items().iter().map(|item| item.id).collect();
    for (at, id) in ids.into_iter().enumerate() {
      let resp = turn
        .request(SlowSvc, Priority::Batch, id)
        .await
        .expect("service answers");
      let _ = turn.answer(at, id.saturating_add(resp));
    }
    Ok(())
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_request_is_the_services_time() {
  let svc_entered = Arc::new(AtomicBool::new(false));
  let svc_gate = SyncGate::new();
  let mut svc_guard = OpenSyncOnDrop::new(svc_gate.clone());
  let svc_obs = EventLog::new();
  let svc_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (svc_team, svc_prod) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_resolved,
      Parts::new(
        GatedSvcBuild {
          entered: Arc::clone(&svc_entered),
          gate: svc_gate,
          add: 100,
        },
        (),
        svc_obs.clone(),
      ),
    )
    .await
    .expect("service launches")
    .into_parts();

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let caller_obs = EventLog::new();
  let caller_resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_stall_notice(None),
    1,
    1,
    4,
  );
  let (caller_team, caller_prod) = pooled::threads::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    caller_resolved,
    Parts::new(SlowCallerBuild, below.edge(), caller_obs.clone())
      .with_service(SlowSvc, Requests::over(svc_prod)),
  )
  .await
  .expect("caller launches")
  .into_parts();

  let stub = send_item(&caller_prod, Priority::Batch, 1, &log).await;
  wait_until_async(
    || svc_entered.load(Ordering::SeqCst),
    "service entered work",
  )
  .await;

  // The service has the request before the caller's thread parks on its reply, and the paused clock
  // waits for no thread: no limit is set until a sample reads the caller parked.
  let start = std::time::Instant::now();
  loop {
    advance_secs(1).await;
    let snapshot = caller_team.snapshot();
    let caller = &snapshot.members()[0];
    if caller.activity() == Activity::Requesting
      && caller.in_poll_for().is_none()
      && caller.woken_for().is_none()
    {
      break;
    }
    assert!(
      start.elapsed() < HANG_GUARD,
      "hung waiting for: the caller parks on its reply"
    );
    std::thread::sleep(Duration::from_millis(1));
  }
  let limit = Limit::After(Duration::from_secs(3));
  let live = caller_team.live();
  live.set_stall_timeout(limit);
  live.set_stall_notice(Some(Duration::from_secs(3)));
  drop(live);
  advance_secs(1).await;
  assert_eq!(caller_team.snapshot().stall_timeout().value(), limit);

  // Wait 4x the caller's stall timeout while the service holds the request.
  advance_secs(12).await;
  assert!(
    !caller_obs.events().iter().any(|event| matches!(
      event,
      Event::Lost(_) | Event::OutOfService(_) | Event::Slow(_)
    )),
    "a wait on a service must not count as the caller's stall time"
  );
  assert_eq!(
    caller_team.snapshot().members()[0].activity(),
    Activity::Requesting
  );

  svc_guard.open();
  wait_until_async(|| stub.outcome().is_some(), "caller item answered").await;
  assert_eq!(stub.outcome(), Some(Ok(102)));

  drop(caller_prod);
  let report = shutdown_after(caller_team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  advance_secs(2).await;
  wait_until_async(|| svc_obs.has_stopped(), "service stops on end of input").await;
  let svc_report = svc_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(svc_report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_request_is_the_services_time() {
  let svc_entered = Arc::new(AtomicBool::new(false));
  let svc_gate = SyncGate::new();
  let mut svc_guard = OpenSyncOnDrop::new(svc_gate.clone());
  let svc_obs = EventLog::new();
  let svc_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (svc_team, svc_prod) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_resolved,
      Parts::new(
        GatedSvcBuild {
          entered: Arc::clone(&svc_entered),
          gate: svc_gate,
          add: 100,
        },
        (),
        svc_obs.clone(),
      ),
    )
    .await
    .expect("service launches")
    .into_parts();

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let caller_obs = EventLog::new();
  let caller_resolved = resolve_opts(
    team_opts(1, Limit::After(Duration::from_secs(3)), Limit::Unlimited),
    1,
    1,
    4,
  );
  let (caller_team, caller_prod) = pooled::tasks::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    caller_resolved,
    Parts::new(AsyncSlowCallerBuild, below.edge(), caller_obs.clone())
      .with_service(SlowSvc, Requests::over(svc_prod)),
  )
  .await
  .expect("caller launches")
  .into_parts();

  let stub = send_item(&caller_prod, Priority::Batch, 1, &log).await;
  wait_until_async(
    || svc_entered.load(Ordering::SeqCst),
    "service entered work",
  )
  .await;

  advance_secs(12).await;
  assert!(
    !caller_obs.events().iter().any(|event| matches!(
      event,
      Event::Lost(_) | Event::OutOfService(_) | Event::Slow(_)
    )),
    "a task's wait on a service must not count as its stall time"
  );
  assert_eq!(
    caller_team.snapshot().members()[0].activity(),
    Activity::Requesting
  );

  svc_guard.open();
  wait_until_async(|| stub.outcome().is_some(), "task caller item answered").await;
  assert_eq!(stub.outcome(), Some(Ok(102)));

  drop(caller_prod);
  let report = shutdown_after(caller_team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  advance_secs(2).await;
  wait_until_async(|| svc_obs.has_stopped(), "service stops on end of input").await;
  let svc_report = svc_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(svc_report.detached(), 0);
}

struct WithdrawSvcBuild {
  entered: Arc<AtomicBool>,
  gate: SyncGate,
  saw_withdrawn: Arc<AtomicBool>,
  done: Arc<AtomicBool>,
}

struct WithdrawSvcWork {
  entered: Arc<AtomicBool>,
  gate: SyncGate,
  saw_withdrawn: Arc<AtomicBool>,
  done: Arc<AtomicBool>,
}

impl crate::Build for WithdrawSvcBuild {
  type State = WithdrawSvcWork;
  type Error = core::convert::Infallible;

  fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    Ok(WithdrawSvcWork {
      entered: Arc::clone(&self.entered),
      gate: self.gate.clone(),
      saw_withdrawn: Arc::clone(&self.saw_withdrawn),
      done: Arc::clone(&self.done),
    })
  }
}

impl crate::Work for WithdrawSvcWork {
  type Item = u64;
  type Output = core::convert::Infallible;
  type Answer = Result<u64, &'static str>;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    turn: &mut crate::Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    self.entered.store(true, Ordering::SeqCst);
    self.gate.wait();
    self
      .saw_withdrawn
      .store(turn.is_withdrawn(0), Ordering::SeqCst);
    self.done.store(true, Ordering::SeqCst);
    Ok(())
  }
}

type RecordedRequestOutcome =
  Arc<Mutex<Option<Result<u64, RequestError<&'static str, &'static str>>>>>;

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_stop_withdraws_a_request() {
  struct RecordingCallerBuild(RecordedRequestOutcome);
  struct RecordingCallerWork(RecordedRequestOutcome);

  impl crate::Build for RecordingCallerBuild {
    type State = RecordingCallerWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(RecordingCallerWork(Arc::clone(&self.0)))
    }
  }

  impl Calls<SlowSvc> for RecordingCallerWork {}

  impl crate::Work for RecordingCallerWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _: &mut (),
      turn: &mut crate::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let outcome = turn.request(SlowSvc, Priority::Batch, turn.items()[0].id);
      *lock(&self.0) = Some(outcome);
      Ok(())
    }
  }

  let entered = Arc::new(AtomicBool::new(false));
  let gate = SyncGate::new();
  let mut gate_guard = OpenSyncOnDrop::new(gate.clone());
  let saw_withdrawn = Arc::new(AtomicBool::new(false));
  let svc_done = Arc::new(AtomicBool::new(false));
  let svc_obs = EventLog::new();
  let svc_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (svc_team, svc_prod) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_resolved,
      Parts::new(
        WithdrawSvcBuild {
          entered: Arc::clone(&entered),
          gate,
          saw_withdrawn: Arc::clone(&saw_withdrawn),
          done: Arc::clone(&svc_done),
        },
        (),
        svc_obs.clone(),
      ),
    )
    .await
    .expect("service launches")
    .into_parts();

  let recorded = Arc::new(Mutex::new(None));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let caller_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (caller_team, caller_prod) = pooled::threads::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    caller_resolved,
    Parts::new(
      RecordingCallerBuild(Arc::clone(&recorded)),
      below.edge(),
      EventLog::new(),
    )
    .with_service(SlowSvc, Requests::over(svc_prod)),
  )
  .await
  .expect("caller launches")
  .into_parts();

  let _stub = send_item(&caller_prod, Priority::Batch, 1, &log).await;
  wait_until_async(|| entered.load(Ordering::SeqCst), "service entered work").await;

  let caller_stop = tokio::spawn(async move {
    caller_team
      .shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(600))))
      .await
  });
  advance_secs(2).await;
  wait_until_async(
    || caller_stop.is_finished(),
    "caller abort finishes cleanly",
  )
  .await;
  let report = caller_stop.await.expect("caller stop joins");
  assert_eq!(report.detached(), 0);
  assert!(matches!(
    *lock(&recorded),
    Some(Err(RequestError::Unanswered(Unanswered::Withdrawn)))
  ));

  gate_guard.open();
  wait_until_async(|| svc_done.load(Ordering::SeqCst), "service saw withdrawal").await;
  assert!(
    saw_withdrawn.load(Ordering::SeqCst),
    "service must see the request as withdrawn after caller aborts"
  );

  drop(caller_prod);
  advance_secs(2).await;
  wait_until_async(|| svc_obs.has_stopped(), "service stops on end of input").await;
  let _ = svc_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_stop_withdraws_a_request() {
  struct RecordingAsyncBuild(RecordedRequestOutcome);
  struct RecordingAsyncWork(RecordedRequestOutcome);

  impl AsyncBuild for RecordingAsyncBuild {
    type State = RecordingAsyncWork;
    type Error = core::convert::Infallible;

    fn build(
      &self,
      _: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(RecordingAsyncWork(Arc::clone(&self.0))))
    }
  }

  impl Calls<SlowSvc> for RecordingAsyncWork {}

  impl AsyncWork for RecordingAsyncWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
      let recorded = Arc::clone(&self.0);
      async move {
        let id = turn.items()[0].id;
        let outcome = turn.request(SlowSvc, Priority::Batch, id).await;
        *lock(&recorded) = Some(outcome);
        Ok(())
      }
    }
  }

  let entered = Arc::new(AtomicBool::new(false));
  let gate = SyncGate::new();
  let mut gate_guard = OpenSyncOnDrop::new(gate.clone());
  let saw_withdrawn = Arc::new(AtomicBool::new(false));
  let svc_done = Arc::new(AtomicBool::new(false));
  let svc_obs = EventLog::new();
  let svc_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (svc_team, svc_prod) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_resolved,
      Parts::new(
        WithdrawSvcBuild {
          entered: Arc::clone(&entered),
          gate,
          saw_withdrawn: Arc::clone(&saw_withdrawn),
          done: Arc::clone(&svc_done),
        },
        (),
        svc_obs.clone(),
      ),
    )
    .await
    .expect("service launches")
    .into_parts();

  let recorded = Arc::new(Mutex::new(None));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let caller_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (caller_team, caller_prod) = pooled::tasks::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    caller_resolved,
    Parts::new(
      RecordingAsyncBuild(Arc::clone(&recorded)),
      below.edge(),
      EventLog::new(),
    )
    .with_service(SlowSvc, Requests::over(svc_prod)),
  )
  .await
  .expect("caller launches")
  .into_parts();

  let _stub = send_item(&caller_prod, Priority::Batch, 1, &log).await;
  wait_until_async(|| entered.load(Ordering::SeqCst), "service entered work").await;

  let caller_stop = tokio::spawn(async move {
    caller_team
      .shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(600))))
      .await
  });
  advance_secs(2).await;
  wait_until_async(
    || caller_stop.is_finished(),
    "caller abort finishes cleanly",
  )
  .await;
  let report = caller_stop.await.expect("caller stop joins");
  assert_eq!(report.detached(), 0);
  assert!(matches!(
    *lock(&recorded),
    Some(Err(RequestError::Unanswered(Unanswered::Withdrawn)))
  ));

  gate_guard.open();
  wait_until_async(
    || svc_done.load(Ordering::SeqCst),
    "service saw task withdrawal",
  )
  .await;
  assert!(
    saw_withdrawn.load(Ordering::SeqCst),
    "service must see the task's request as withdrawn after caller aborts"
  );

  drop(caller_prod);
  advance_secs(2).await;
  wait_until_async(|| svc_obs.has_stopped(), "service stops on end of input").await;
  let _ = svc_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_request_whose_drop_hangs_holds_nothing_of_the_services() {
  struct GateOnDropReq {
    drop_entered: Arc<AtomicBool>,
    drop_gate: SyncGate,
  }

  impl Drop for GateOnDropReq {
    fn drop(&mut self) {
      self.drop_entered.store(true, Ordering::SeqCst);
      self.drop_gate.wait();
    }
  }

  #[derive(Clone, Copy)]
  struct CapOneSvc;

  impl Service for CapOneSvc {
    type Request = GateOnDropReq;
    type Response = u64;
    type Error = &'static str;
    type Fault = &'static str;
    type Lane = Priority;
  }

  struct CapOneSvcBuild;
  struct CapOneSvcWork;

  impl crate::Build for CapOneSvcBuild {
    type State = CapOneSvcWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CapOneSvcWork)
    }
  }

  impl crate::Work for CapOneSvcWork {
    type Item = GateOnDropReq;
    type Output = core::convert::Infallible;
    type Answer = Result<u64, &'static str>;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _: &mut (),
      turn: &mut crate::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for at in 0..turn.items().len() {
        let _ = turn.answer(at, Ok(1));
      }
      Ok(())
    }
  }

  struct HangingDropCallerBuild {
    drop_entered: Arc<AtomicBool>,
    drop_gate: SyncGate,
  }

  struct HangingDropCallerWork {
    drop_entered: Arc<AtomicBool>,
    drop_gate: SyncGate,
  }

  impl crate::Build for HangingDropCallerBuild {
    type State = HangingDropCallerWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(HangingDropCallerWork {
        drop_entered: Arc::clone(&self.drop_entered),
        drop_gate: self.drop_gate.clone(),
      })
    }
  }

  impl Calls<CapOneSvc> for HangingDropCallerWork {}

  impl crate::Work for HangingDropCallerWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _: &mut (),
      turn: &mut crate::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let req = GateOnDropReq {
        drop_entered: Arc::clone(&self.drop_entered),
        drop_gate: self.drop_gate.clone(),
      };
      let _ = turn.request(CapOneSvc, Priority::Batch, req);
      Ok(())
    }
  }

  let svc_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 1);
  let (svc_team, svc_prod) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_resolved,
      Parts::new(CapOneSvcBuild, (), EventLog::new()),
    )
    .await
    .expect("service launches")
    .into_parts();

  // Hold the single slot on Priority::Batch so the caller's reserve must park.
  let probe_prod = svc_prod.clone();
  let mut held_permit = Some(
    probe_prod
      .reserve_owned(Priority::Batch)
      .await
      .expect("single slot available"),
  );

  let drop_entered = Arc::new(AtomicBool::new(false));
  let drop_gate = SyncGate::new();
  let mut drop_guard = OpenSyncOnDrop::new(drop_gate.clone());

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let caller_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (caller_team, caller_prod) = pooled::threads::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    caller_resolved,
    Parts::new(
      HangingDropCallerBuild {
        drop_entered: Arc::clone(&drop_entered),
        drop_gate,
      },
      below.edge(),
      EventLog::new(),
    )
    .with_service(CapOneSvc, Requests::over(svc_prod)),
  )
  .await
  .expect("caller launches")
  .into_parts();

  let _stub = send_item(&caller_prod, Priority::Batch, 1, &log).await;
  wait_until_async(
    || {
      svc_team
        .snapshot()
        .lanes()
        .iter()
        .find(|lane| lane.name() == Priority::Batch.as_str())
        .is_some_and(|lane| lane.senders_waiting() == 1)
    },
    "caller reserve parked on service",
  )
  .await;

  let caller_stop = tokio::spawn(async move {
    caller_team
      .shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(600))))
      .await
  });

  // Drive ticks until the stopped caller enters `GateOnDropReq::drop` without expiring the grace.
  for _ in 0..50 {
    if drop_entered.load(Ordering::SeqCst) {
      break;
    }
    advance_secs(1).await;
    std::thread::sleep(Duration::from_millis(20));
  }
  assert!(
    drop_entered.load(Ordering::SeqCst),
    "stopped caller must enter the unsent request's Drop"
  );

  // While the request's Drop is still hanging, the parked reserve must already have been released.
  let waiting_during_drop = svc_team
    .snapshot()
    .lanes()
    .iter()
    .find(|lane| lane.name() == Priority::Batch.as_str())
    .map_or(usize::MAX, |lane| lane.senders_waiting());
  assert_eq!(
    waiting_during_drop, 0,
    "parked reserve must be released before dropping the unsent request"
  );
  drop(held_permit.take());
  assert!(
    probe_prod.try_reserve(Priority::Batch).is_ok(),
    "another caller must immediately take the service's unit while the request's Drop hangs"
  );

  drop_guard.open();
  wait_until_async(
    || caller_stop.is_finished(),
    "caller stop finishes cleanly after drop gate opens",
  )
  .await;
  let report = caller_stop.await.expect("caller stop joins");
  assert_eq!(report.detached(), 0);

  drop(caller_prod);
  drop(probe_prod);
  let _ = shutdown_after(svc_team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_duplicate_service_releases_the_earlier_handle_where_it_is_declared() {
  let obs_a = EventLog::new();
  let gate_a = SyncGate::new();
  gate_a.open();
  let svc_a_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (svc_a_team, svc_a_prod) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_a_resolved,
      Parts::new(
        GatedSvcBuild {
          entered: Arc::new(AtomicBool::new(false)),
          gate: gate_a,
          add: 10,
        },
        (),
        obs_a.clone(),
      ),
    )
    .await
    .expect("service A launches")
    .into_parts();

  let obs_b = EventLog::new();
  let gate_b = SyncGate::new();
  gate_b.open();
  let svc_b_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (svc_b_team, svc_b_prod) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_b_resolved,
      Parts::new(
        GatedSvcBuild {
          entered: Arc::new(AtomicBool::new(false)),
          gate: gate_b,
          add: 20,
        },
        (),
        obs_b.clone(),
      ),
    )
    .await
    .expect("service B launches")
    .into_parts();

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let caller_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let parts = Parts::new(SlowCallerBuild, below.edge(), EventLog::new())
    .with_service(SlowSvc, Requests::over(svc_a_prod))
    .with_service(SlowSvc, Requests::over(svc_b_prod));

  // Service A's one handle went where the second declaration replaced it: no team is launched yet,
  // and A sees its end of input.
  for _ in 0..50 {
    if obs_a.has_stopped() {
      break;
    }
    advance_secs(1).await;
    std::thread::sleep(Duration::from_millis(20));
  }
  assert!(
    obs_a.has_stopped(),
    "a replaced handle must drop where it is replaced"
  );
  assert!(!obs_b.has_stopped());

  let (caller_team, caller_prod) =
    pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, caller_resolved, parts)
      .await
      .expect("caller launches")
      .into_parts();

  let stub = send_item(&caller_prod, Priority::Batch, 5, &log).await;
  wait_until_async(
    || stub.outcome().is_some(),
    "caller item answered by service B",
  )
  .await;
  assert_eq!(
    stub.outcome(),
    Some(Ok(30)),
    "later declaration (service B: +20) must stand: 5 + (5 + 20) = 30"
  );

  drop(caller_prod);
  let report = shutdown_after(caller_team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  advance_secs(2).await;
  wait_until_async(|| obs_b.has_stopped(), "service B stops on end of input").await;
  let _ = svc_a_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  let _ = svc_b_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_dropped_request_door_cleans_up_its_parked_reserve() {
  struct DropPendingCallerBuild;
  struct DropPendingCallerWork;

  impl AsyncBuild for DropPendingCallerBuild {
    type State = DropPendingCallerWork;
    type Error = core::convert::Infallible;

    fn build(
      &self,
      _: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(DropPendingCallerWork))
    }
  }

  impl Calls<SlowSvc> for DropPendingCallerWork {}

  impl AsyncWork for DropPendingCallerWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      {
        let mut req = pin!(turn.request(SlowSvc, Priority::Batch, id));
        let pending = poll_fn(|cx| Poll::Ready(req.as_mut().poll(cx).is_pending())).await;
        assert!(pending, "request must park on full capacity-1 service");
        // Drop `req` while pending; the turn's cleanup must release its parked reserve.
      }
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let gate = SyncGate::new();
  gate.open();
  let svc_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 1);
  let (svc_team, svc_prod) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_resolved,
      Parts::new(
        GatedSvcBuild {
          entered: Arc::new(AtomicBool::new(false)),
          gate,
          add: 1,
        },
        (),
        EventLog::new(),
      ),
    )
    .await
    .expect("service launches")
    .into_parts();

  let probe_prod = svc_prod.clone();
  let mut held_permit = Some(
    probe_prod
      .reserve_owned(Priority::Batch)
      .await
      .expect("single slot available"),
  );

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let caller_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (caller_team, caller_prod) = pooled::tasks::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    caller_resolved,
    Parts::new(DropPendingCallerBuild, below.edge(), EventLog::new())
      .with_service(SlowSvc, Requests::over(svc_prod)),
  )
  .await
  .expect("caller launches")
  .into_parts();

  let stub = send_item(&caller_prod, Priority::Batch, 7, &log).await;
  wait_until_async(
    || stub.outcome().is_some(),
    "caller item answered after dropped request door",
  )
  .await;
  assert_eq!(stub.outcome(), Some(Ok(7)));

  wait_until_async(
    || {
      svc_team
        .snapshot()
        .lanes()
        .iter()
        .find(|lane| lane.name() == Priority::Batch.as_str())
        .is_some_and(|lane| lane.senders_waiting() == 0)
    },
    "parked reserve released by dropped request door cleanup",
  )
  .await;

  drop(held_permit.take());
  assert!(
    probe_prod.try_reserve(Priority::Batch).is_ok(),
    "service unit must be immediately available after dropped request door cleanup"
  );

  drop(caller_prod);
  let report = shutdown_after(caller_team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  drop(probe_prod);
  let _ = shutdown_after(svc_team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn cancelled_and_refused_launches_release_service_producers_immediately() {
  type EchoSvcProducer = pooled::Producer<u64, Reply<u64, &'static str, &'static str>, Priority>;

  async fn start_echo_service() -> (Team, EchoSvcProducer, EventLog) {
    let obs = EventLog::new();
    let gate = SyncGate::new();
    gate.open();
    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
    let (team, producer) =
      pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
        TokioRuntime,
        resolved,
        Parts::new(
          GatedSvcBuild {
            entered: Arc::new(AtomicBool::new(false)),
            gate,
            add: 1,
          },
          (),
          obs.clone(),
        ),
      )
      .await
      .expect("service starts")
      .into_parts();
    (team, producer, obs)
  }

  // Part 1: a refused launch closes its service cell before `Err(Unstaffed)` is delivered; a
  // handle that was replaced went before it.
  let (svc_team_refused_old, svc_prod_refused_old, svc_obs_refused_old) =
    start_echo_service().await;
  let (svc_team_refused, svc_prod_refused, svc_obs_refused) = start_echo_service().await;

  let refuse_build = FnBuild::new(|_| Err::<super::AnswerWork, _>(Unbuilt::Never("refused")));
  let caller_resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let refused = pooled::threads::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    caller_resolved,
    Parts::new(refuse_build, below.edge(), EventLog::new())
      .with_service(SlowSvc, Requests::over(svc_prod_refused_old))
      .with_service(SlowSvc, Requests::over(svc_prod_refused)),
  )
  .await;
  assert!(refused.is_err(), "launch must be refused by Unbuilt::Never");

  // Both replaced and active services see end of input immediately once launch returns Err.
  advance_secs(2).await;
  wait_until_async(
    || svc_obs_refused_old.has_stopped() && svc_obs_refused.has_stopped(),
    "both replaced and active services stop on end of input after refused launch",
  )
  .await;
  let _ = svc_team_refused_old
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  let _ = svc_team_refused
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;

  // Part 2: dropping a pending launch future closes its service cell at once, without waiting for
  // the supervisor's next sample tick.
  let (svc_team_cancel_old, svc_prod_cancel_old, svc_obs_cancel_old) = start_echo_service().await;
  let (svc_team_cancel, svc_prod_cancel, svc_obs_cancel) = start_echo_service().await;

  let build_gate = SyncGate::new();
  let mut build_guard = OpenSyncOnDrop::new(build_gate.clone());
  let blocking_build = FnBuild::new({
    let gate = build_gate.clone();
    move |_| {
      gate.wait();
      Ok(super::AnswerWork)
    }
  });
  let caller_resolved2 = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_secs(600)),
    1,
    1,
    4,
  );
  let below2 = Below::<(u64, u64)>::new(8, &log);
  {
    let mut pending_launch = pin!(pooled::threads::<_, _, Ticket, _, _, _>(
      TokioRuntime,
      caller_resolved2,
      Parts::new(blocking_build, below2.edge(), EventLog::new())
        .with_service(SlowSvc, Requests::over(svc_prod_cancel_old))
        .with_service(SlowSvc, Requests::over(svc_prod_cancel)),
    ));
    let pending = poll_fn(|cx| Poll::Ready(pending_launch.as_mut().poll(cx).is_pending())).await;
    assert!(
      pending,
      "launch must stay pending while build waits on gate"
    );
    // Drop `pending_launch` while the caller's sample period is 600s away.
  }

  // Even after only 2s (long before the caller's 600s sample period), both replaced and active
  // services see end of input: the one where it was replaced, the other as the launch went.
  advance_secs(2).await;
  wait_until_async(
    || svc_obs_cancel_old.has_stopped() && svc_obs_cancel.has_stopped(),
    "both replaced and active services stop immediately after cancelled launch",
  )
  .await;
  build_guard.open();
  let _ = svc_team_cancel_old
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  let _ = svc_team_cancel
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_a_body_that_waits_for_the_stop_ends_at_an_abort() {
  struct Own {
    woken: AtomicBool,
    task: Mutex<Option<Waker>>,
  }

  impl std::task::Wake for Own {
    fn wake(self: Arc<Self>) {
      self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
      self.woken.store(true, Ordering::SeqCst);
      let task = lock(&self.task).take();
      if let Some(task) = task {
        task.wake();
      }
    }
  }

  struct WaitingBuild(Arc<AtomicBool>);
  struct WaitingWork(Arc<AtomicBool>);

  impl AsyncBuild for WaitingBuild {
    type State = WaitingWork;
    type Error = core::convert::Infallible;

    fn build(
      &self,
      _: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(WaitingWork(Arc::clone(&self.0))))
    }
  }

  impl AsyncWork for WaitingWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let waiting = Arc::clone(&self.0);
      let own = Arc::new(Own {
        woken: AtomicBool::new(true),
        task: Mutex::new(None),
      });
      let mut stopping = pin!(turn.stopping());
      poll_fn(|cx| {
        *lock(&own.task) = Some(cx.waker().clone());
        if !own.woken.swap(false, Ordering::SeqCst) {
          return Poll::Pending;
        }
        let polled = stopping
          .as_mut()
          .poll(&mut Context::from_waker(&Waker::from(Arc::clone(&own))));
        if polled.is_pending() {
          waiting.store(true, Ordering::SeqCst);
        }
        polled
      })
      .await;
      let id = turn.items()[0].id;
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let waiting = Arc::new(AtomicBool::new(false));
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (team, producer) = pooled::tasks::<_, _, Ticket, _, _, _>(
    TokioRuntime,
    resolved,
    Parts::new(
      WaitingBuild(Arc::clone(&waiting)),
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("launch succeeds")
  .into_parts();

  let stub = send_item(&producer, Priority::Batch, 42, &log).await;
  settle().await;
  assert!(
    waiting.load(Ordering::SeqCst),
    "the body must park in its wait for the stop before the abort begins"
  );

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(10)))));
  let answered = match poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await {
    Poll::Ready(report) => Some(report),
    Poll::Pending => {
      advance_secs(1).await;
      match poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await {
        Poll::Ready(report) => Some(report),
        Poll::Pending => None,
      }
    }
  };
  let Some(report) = answered else {
    advance_secs(10).await;
    let _ = stop.await;
    panic!("the stop has not answered after one second");
  };
  assert_eq!(report.detached(), 0);
  assert_eq!(stub.outcome(), Some(Ok(42)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_a_streams_items_are_answered_in_order_on_one_state() {
  static NEXT_STATE: AtomicUsize = AtomicUsize::new(1);

  struct StreamState {
    id: usize,
  }

  impl Default for StreamState {
    fn default() -> Self {
      Self {
        id: NEXT_STATE.fetch_add(1, Ordering::SeqCst),
      }
    }
  }

  struct OrderBuild {
    seen: Arc<Mutex<Vec<(usize, u64, bool)>>>,
    done_tx: std::sync::mpsc::Sender<u64>,
  }

  struct OrderWork {
    seen: Arc<Mutex<Vec<(usize, u64, bool)>>>,
    done_tx: std::sync::mpsc::Sender<u64>,
  }

  impl Build for OrderBuild {
    type State = OrderWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(OrderWork {
        seen: Arc::clone(&self.seen),
        done_tx: self.done_tx.clone(),
      })
    }
  }

  impl Work for OrderWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = StreamState;

    fn work(
      &mut self,
      stream: &mut Self::Stream,
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      let last = turn.is_last(0);
      lock(&self.seen).push((stream.id, id, last));
      turn.emit(0, (id, 0)).expect("emit succeeds");
      turn.answer(0, id).expect("answer succeeds");
      let _ = self.done_tx.send(id);
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let (done_tx, done_rx) = std::sync::mpsc::channel();
  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    8,
    None,
  );
  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      OrderBuild {
        seen: Arc::clone(&seen),
        done_tx,
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();

  let mut stubs = Vec::new();
  for id in 1..=6_u64 {
    let mut addr = Address::new(10_u64);
    if id == 6 {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
  }
  for _ in 0..6 {
    done_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("stream 1 item completes");
  }

  // Open a second stream on key 10 after stream 1 ends.
  let (t7, s7) = Ticket::new(7, &log);
  producer
    .reserve(&Address::new(10_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 7")
    .send(Item::new(7), t7)
    .expect("send 7");
  assert_eq!(
    done_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item 7 completes"),
    7
  );

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);

  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
  assert_eq!(s7.outcome(), Some(Ok(7)));

  let recorded = lock(&seen).clone();
  assert_eq!(recorded.len(), 7);
  let first_state = recorded[0].0;
  for (idx, &(state_id, id, last)) in recorded[..6].iter().enumerate() {
    assert_eq!(state_id, first_state, "all 6 items share one stream state");
    assert_eq!(id, u64::try_from(idx + 1).unwrap());
    assert_eq!(last, idx == 5);
  }
  assert_ne!(
    recorded[6].0, first_state,
    "next stream on same key gets a fresh state"
  );
  assert!(recorded[6].2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_a_keys_drop_runs_outside_the_tables_lock() {
  struct DropHook {
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    gate: SyncGate,
  }

  struct GatedKey {
    id: u64,
    hook: Option<Arc<DropHook>>,
  }

  impl PartialEq for GatedKey {
    fn eq(&self, other: &Self) -> bool {
      self.id == other.id
    }
  }

  impl Eq for GatedKey {}

  impl core::hash::Hash for GatedKey {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
      self.id.hash(state);
    }
  }

  impl Drop for GatedKey {
    fn drop(&mut self) {
      if let Some(hook) = self.hook.take() {
        if let Some(tx) = lock(&hook.entered).take() {
          let _ = tx.send(());
        }
        hook.gate.wait();
      }
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let work_gate = SyncGate::new();
  let mut work_guard = OpenSyncOnDrop::new(work_gate.clone());
  let drop_gate = SyncGate::new();
  let mut drop_guard = OpenSyncOnDrop::new(drop_gate.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();

  let build = FnBuild::new(move |_| {
    let gate = work_gate.clone();
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      gate.wait();
      let id = turn.items()[0].id;
      let _ = turn.answer(0, id);
      Ok(())
    }))
  });

  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    None,
  );
  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, GatedKey, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(build, below.edge(), EventLog::new()),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();

  let hook = Arc::new(DropHook {
    entered: Mutex::new(Some(entered_tx)),
    gate: drop_gate.clone(),
  });
  let (t1, s1) = Ticket::new(1, &log);
  {
    let addr1 = Address::new(GatedKey {
      id: 1,
      hook: Some(hook),
    })
    .ending();
    producer
      .reserve(&addr1, Priority::Batch)
      .await
      .expect("reserve 1")
      .send(Item::new(1), t1)
      .expect("send 1");
    // Drop `addr1` here so the stream table's line holds the sole remaining Arc<GatedKey>.
  }

  // Let member 0 finish item 1, which removes key 1's line and enters `GatedKey::drop`.
  work_guard.open();
  entered_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("key 1's Drop entered");

  // While key 1's Drop waits on `drop_gate`, another key's lookup must go through.
  let producer2 = producer.clone();
  let (lookup_tx, lookup_rx) = std::sync::mpsc::channel();
  let helper = std::thread::spawn(move || {
    let addr2 = Address::new(GatedKey { id: 2, hook: None }).ending();
    let res = producer2.try_reserve(&addr2, Priority::Batch);
    let _ = lookup_tx.send(res.is_ok());
    drop(res);
  });

  let lookup_result = lookup_rx.recv_timeout(Duration::from_secs(5));
  // Always open the drop gate before asserting so a failing plant never deadlocks teardown.
  drop_guard.open();
  helper.join().expect("helper thread joins");

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert_eq!(s1.outcome(), Some(Ok(1)));

  assert_eq!(
    lookup_result,
    Ok(true),
    "another key's lookup must go through while key 1's Drop waits on its gate"
  );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_an_unbuildable_queue_refuses_launch() {
  // 64 MiB item at depth 2^22: `resolve` probes `()` (32 MiB ring, valid), while the real item's
  // ring requires 256 TiB and is refused before any member starts.
  type Huge = [u64; 1 << 23];

  struct HugeBuild(Arc<AtomicUsize>);
  struct HugeWork;

  impl Build for HugeBuild {
    type State = HugeWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      self.0.fetch_add(1, Ordering::SeqCst);
      Ok(HugeWork)
    }
  }

  impl Work for HugeWork {
    type Item = Huge;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(&mut self, _: &mut (), _turn: &mut Turn<'_, Self>) -> Result<(), Fault<Self::Fault>> {
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let built = Arc::new(AtomicUsize::new(0));
  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    1 << 22,
    None,
  );
  let launched = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(HugeBuild(Arc::clone(&built)), below.edge(), EventLog::new()),
  )
  .await;

  match launched {
    Err(unstaffed) => {
      assert!(
        matches!(unstaffed.cause(), LaunchFailure::Queue),
        "expected LaunchFailure::Queue, got {:?}",
        unstaffed.cause()
      );
      assert_eq!(built.load(Ordering::SeqCst), 0);
    }
    Ok(staffed) => {
      let (team, producer) = staffed.into_parts();
      drop(producer);
      let _ = team
        .shutdown(Shutdown::Abort(Grace::after(Duration::ZERO)))
        .await;
      panic!("expected LaunchFailure::Queue for unbuildable queue depth, but launch succeeded");
    }
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_a_full_stream_holds_its_own_producer_alone() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let gate1 = SyncGate::new();
  let mut guard1 = OpenSyncOnDrop::new(gate1.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();
  let (k2_tx, k2_rx) = std::sync::mpsc::channel();

  let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
  let build = FnBuild::new(move |_| {
    let gate1 = gate1.clone();
    let entered_tx = Arc::clone(&entered_tx);
    let k2_tx = k2_tx.clone();
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let id = turn.items()[0].id;
      if id == 1 {
        if let Some(tx) = lock(&entered_tx).take() {
          let _ = tx.send(());
        }
        gate1.wait();
      }
      let _ = turn.answer(0, id);
      if id == 10 {
        let _ = k2_tx.send(());
      }
      Ok(())
    }))
  });

  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    1,
    None,
  );
  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(build, below.edge(), EventLog::new()),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();

  // Stall item 1 on key 1, then fill key 1's depth-1 queue with item 2.
  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");
  entered_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("item 1 entered work");

  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2), t2)
    .expect("send 2");

  // Start waiting reserve for item 3 on full key 1.
  let (p3_done_tx, mut p3_done_rx) = tokio::sync::oneshot::channel();
  let prod_k1 = producer.clone();
  let (t3, s3) = Ticket::new(3, &log);
  let waiter = tokio::spawn(async move {
    let permit = prod_k1
      .reserve(&Address::new(1_u64).ending(), Priority::Batch)
      .await
      .expect("reserve 3 eventually succeeds");
    let _ = p3_done_tx.send(());
    permit.send(Item::new(3), t3).expect("send 3");
  });

  // Key 2 is completely unobstructed while key 1's producer waits on key 1's full queue.
  let (t10, s10) = Ticket::new(10, &log);
  producer
    .reserve(&Address::new(2_u64).ending(), Priority::Batch)
    .await
    .expect("reserve key 2 succeeds")
    .send(Item::new(10), t10)
    .expect("send key 2");
  k2_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("key 2 item 10 completes while key 1 is stalled");
  assert!(
    p3_done_rx.try_recv().is_err(),
    "key 1's producer must still be waiting while gate1 is closed"
  );

  guard1.open();
  waiter.await.expect("waiter joins");
  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(s3.outcome(), Some(Ok(3)));
  assert_eq!(s10.outcome(), Some(Ok(10)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_try_reserve_on_a_full_stream_leaves_nothing_behind() {
  static NEXT_STATE: AtomicUsize = AtomicUsize::new(1);

  struct TraceState(usize);

  impl Default for TraceState {
    fn default() -> Self {
      Self(NEXT_STATE.fetch_add(1, Ordering::SeqCst))
    }
  }

  struct FullBuild {
    gate: SyncGate,
    entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    seen: Arc<Mutex<Vec<(usize, u64, bool)>>>,
  }

  struct FullWork {
    gate: SyncGate,
    entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    seen: Arc<Mutex<Vec<(usize, u64, bool)>>>,
  }

  impl Build for FullBuild {
    type State = FullWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FullWork {
        gate: self.gate.clone(),
        entered: Arc::clone(&self.entered),
        seen: Arc::clone(&self.seen),
      })
    }
  }

  impl Work for FullWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = TraceState;

    fn work(
      &mut self,
      stream: &mut Self::Stream,
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      let last = turn.is_last(0);
      lock(&self.seen).push((stream.0, id, last));
      if id == 1 {
        if let Some(tx) = lock(&self.entered).take() {
          let _ = tx.send(());
        }
        self.gate.wait();
      }
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let gate = SyncGate::new();
  let mut guard = OpenSyncOnDrop::new(gate.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();
  let seen = Arc::new(Mutex::new(Vec::new()));

  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    1,
    None,
  );
  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      FullBuild {
        gate,
        entered: Arc::new(Mutex::new(Some(entered_tx))),
        seen: Arc::clone(&seen),
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");
  entered_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("item 1 entered");

  // Fill key 1's depth-1 queue with item 2.
  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2), t2)
    .expect("send 2");

  // `try_reserve` with `ending()` on the full stream returns `Full` and must withdraw its seal
  // and leave nothing behind.
  let res = producer.try_reserve(&Address::new(1_u64).ending(), Priority::Batch);
  assert!(
    matches!(res, Err(TryRefused::Full)),
    "try_reserve on full stream must return Full"
  );

  guard.open();

  // Items 3 and 4 (ending) must still join the SAME stream state!
  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 3")
    .send(Item::new(3), t3)
    .expect("send 3");
  let (t4, s4) = Ticket::new(4, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 4")
    .send(Item::new(4), t4)
    .expect("send 4");

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(s3.outcome(), Some(Ok(3)));
  assert_eq!(s4.outcome(), Some(Ok(4)));

  let recorded = lock(&seen).clone();
  assert_eq!(recorded.len(), 4);
  let state0 = recorded[0].0;
  assert!(
    recorded.iter().all(|&(st, _, _)| st == state0),
    "dropped Full ending try_reserve must leave stream open on the same state: {recorded:?}"
  );
  assert!(!recorded[2].2);
  assert!(recorded[3].2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_panics_in_key_scope_and_placer_leave_the_table_working() {
  #[derive(Clone, Debug)]
  struct PanickyKey {
    id: u64,
    panic_hash: bool,
    panic_eq: bool,
    panic_place: bool,
  }

  impl PanickyKey {
    const fn good(id: u64) -> Self {
      Self {
        id,
        panic_hash: false,
        panic_eq: false,
        panic_place: false,
      }
    }
  }

  impl PartialEq for PanickyKey {
    fn eq(&self, other: &Self) -> bool {
      assert!(
        !self.panic_eq && !other.panic_eq,
        "key Eq panicked intentionally"
      );
      self.id == other.id
    }
  }

  impl Eq for PanickyKey {}

  impl core::hash::Hash for PanickyKey {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
      assert!(!self.panic_hash, "key Hash panicked intentionally");
      self.id.hash(state);
    }
  }

  #[derive(Clone, Debug)]
  struct PanickyScope {
    rank: u64,
    panic_ord: bool,
  }

  impl PartialEq for PanickyScope {
    fn eq(&self, other: &Self) -> bool {
      self.cmp(other) == core::cmp::Ordering::Equal
    }
  }

  impl Eq for PanickyScope {}

  impl PartialOrd for PanickyScope {
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
      Some(self.cmp(other))
    }
  }

  impl Ord for PanickyScope {
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
      assert!(
        !self.panic_ord && !other.panic_ord,
        "scope Ord panicked intentionally"
      );
      self.rank.cmp(&other.rank)
    }
  }

  struct PanickyPlacer;

  impl Placer<PanickyKey> for PanickyPlacer {
    fn place(&self, key: &PanickyKey, _members: &Members<'_>) -> Option<MemberIndex> {
      assert!(!key.panic_place, "placer panicked intentionally");
      None
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    None,
  );
  let (team, producer) =
    keyed::threads::<_, _, Ticket, _, _, _, PanickyKey, PanickyScope, Movable, PanickyPlacer>(
      TokioRuntime,
      opts,
      Partitioner::new().with_placer(PanickyPlacer),
      Parts::new(answer_build(), below.edge(), EventLog::new()),
    )
    .await
    .expect("keyed launch succeeds")
    .into_parts();

  // Seed key 1 under scope 1 so subsequent lookups on key 1 exercise `Eq` and `Ord`.
  let (t0, s0) = Ticket::new(100, &log);
  let seed_addr = Address::new(PanickyKey::good(1)).under(PanickyScope {
    rank: 1,
    panic_ord: false,
  });
  producer
    .reserve(&seed_addr, Priority::Batch)
    .await
    .expect("seed reserve")
    .send(Item::new(100), t0)
    .expect("seed send");

  let cases = [
    (
      "Hash",
      Address::new(PanickyKey {
        id: 1,
        panic_hash: true,
        panic_eq: false,
        panic_place: false,
      }),
    ),
    (
      "Eq",
      Address::new(PanickyKey {
        id: 1,
        panic_hash: false,
        panic_eq: true,
        panic_place: false,
      }),
    ),
    (
      "Ord",
      Address::new(PanickyKey::good(1)).under(PanickyScope {
        rank: 2,
        panic_ord: true,
      }),
    ),
    (
      "Placer",
      Address::new(PanickyKey {
        id: 2,
        panic_hash: false,
        panic_eq: false,
        panic_place: true,
      }),
    ),
  ];

  let mut stubs = vec![(100, s0)];
  for (id, (name, bad_addr)) in (1_u64..).zip(cases) {
    let p = producer.clone();
    let err = tokio::spawn(async move {
      let _ = p.reserve(&bad_addr, Priority::Batch).await;
    })
    .await
    .expect_err("panicking caller callback must unwind through reserve");
    assert!(
      err.is_panic(),
      "{name} panic must propagate as a task panic"
    );

    // Table must remain intact and accept the next reserve.
    let (ticket, stub) = Ticket::new(id, &log);
    let good = Address::new(PanickyKey::good(10 + id)).ending();
    producer
      .reserve(&good, Priority::Batch)
      .await
      .expect("reserve after panic succeeds")
      .send(Item::new(id), ticket)
      .expect("send after panic succeeds");
    stubs.push((id, stub));
  }

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_snapshot_reads_stream_counts_and_lanes() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let gate = SyncGate::new();
  let mut guard = OpenSyncOnDrop::new(gate.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();

  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    let entered_tx = entered_tx.clone();
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let id = turn.items()[0].id;
      if id == 1 || id == 3 {
        let _ = entered_tx.send(id);
        gate.wait();
      }
      let _ = turn.answer(0, id);
      Ok(())
    }))
  });

  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    Some(2),
  );
  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(build, below.edge(), EventLog::new()),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();

  // Occupy both members on key 1 (Batch) and key 2 (Interactive).
  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");
  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(2_u64), Priority::Interactive)
    .await
    .expect("reserve 3")
    .send(Item::new(3), t3)
    .expect("send 3");
  for _ in 0..2 {
    entered_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("member entered turn");
  }

  // Queue 1 item in Batch on key 1 and 1 item in Interactive on key 2.
  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2), t2)
    .expect("send 2");
  let (t4, s4) = Ticket::new(4, &log);
  producer
    .reserve(&Address::new(2_u64).ending(), Priority::Interactive)
    .await
    .expect("reserve 4")
    .send(Item::new(4), t4)
    .expect("send 4");

  // Key 3 hits max_streams = 2, creating 1 tombstone.
  let capped = producer
    .reserve(&Address::new(3_u64), Priority::Batch)
    .await;
  assert!(matches!(
    capped,
    Err(Refused::Displaced(Displacement::Capped))
  ));

  // Raise cap to 3 and open unassigned key 4 while both members are busy.
  producer.live().set_max_streams(Some(nz(3)));
  let (t5, s5) = Ticket::new(5, &log);
  producer
    .reserve(&Address::new(4_u64).ending(), Priority::Batch)
    .await
    .expect("reserve key 4")
    .send(Item::new(5), t5)
    .expect("send key 4");

  let snap = team.snapshot();
  assert_eq!(snap.open_streams(), 3);
  assert_eq!(snap.unassigned(), 1);
  assert_eq!(snap.tombstones(), 1);
  assert_eq!(snap.tracked_keys(), 4);
  assert_eq!(snap.lanes()[Priority::Interactive.index()].queued(), 1);
  assert_eq!(snap.lanes()[Priority::Batch.index()].queued(), 2);

  guard.open();
  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  for (id, stub) in [(1, s1), (2, s2), (3, s3), (4, s4), (5, s5)] {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_live_options_take_effect() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    Some(1),
  );
  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(answer_build(), below.edge(), EventLog::new()),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();

  let live = producer.live();
  // Open key 1 (non-ending) so it occupies the cap of 1.
  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");

  // Key 2 is capped at max_streams = 1.
  assert!(matches!(
    producer
      .reserve(&Address::new(2_u64).ending(), Priority::Batch)
      .await,
    Err(Refused::Displaced(Displacement::Capped))
  ));

  // Raising max_streams takes effect immediately for the next opening.
  live.set_max_streams(Some(nz(2)));
  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(2_u64), Priority::Batch)
    .await
    .expect("reserve 2 after raising cap")
    .send(Item::new(2), t2)
    .expect("send 2");

  // Removing max_streams allows key 3 too.
  live.set_max_streams(None);
  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(3_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 3 after removing cap")
    .send(Item::new(3), t3)
    .expect("send 3");

  live.set_stall_timeout(Limit::After(Duration::from_secs(30)));
  wait_until_async(
    || team.snapshot().stall_timeout().value() == Limit::After(Duration::from_secs(30)),
    "live stall timeout reflected in snapshot",
  )
  .await;

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(s3.outcome(), Some(Ok(3)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_a_dropped_launch_stops_cleanly() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let build_gate = SyncGate::new();
  let mut build_guard = OpenSyncOnDrop::new(build_gate.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();
  let (stopped_tx, stopped_rx) = std::sync::mpsc::channel();
  let observer = EventLog::new();
  let stopped_slot = Arc::new(Mutex::new(Some(stopped_tx)));
  observer.on_event(move |event| {
    if matches!(event, Event::Stopped(_))
      && let Some(tx) = lock(&stopped_slot).take()
    {
      let _ = tx.send(());
    }
  });

  let entered_slot = Arc::new(Mutex::new(Some(entered_tx)));
  let build = FnBuild::new(move |_| {
    if let Some(tx) = lock(&entered_slot).take() {
      let _ = tx.send(());
    }
    build_gate.wait();
    Ok(super::AnswerWork)
  });

  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    None,
  );
  {
    let mut pending_launch = pin!(keyed::threads::<
      _,
      _,
      Ticket,
      _,
      _,
      _,
      u64,
      u64,
      Movable,
      Pull,
    >(
      TokioRuntime,
      opts,
      Partitioner::new(),
      Parts::new(build, below.edge(), observer.clone()),
    ));
    let pending = poll_fn(|cx| Poll::Ready(pending_launch.as_mut().poll(cx).is_pending())).await;
    assert!(pending, "launch stays pending while build waits on gate");
    entered_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("member entered build");
    // Drop the launch future in flight.
  }

  build_guard.open();
  stopped_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("dropped keyed launch stops cleanly");
  assert!(observer.has_stopped());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_a_doom_crosses_two_teams_in_order() {
  #[derive(Debug, Clone, PartialEq, Eq)]
  enum T2Event {
    Output(u64),
    Settled(u64, Fate),
    Ended(Fate),
    StateDropped,
  }

  #[derive(Clone)]
  struct Team2Downstream {
    events: Arc<Mutex<Vec<T2Event>>>,
    ended_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<Fate>>>>,
  }

  impl Downstream<u64, (u64, u64)> for Team2Downstream {
    fn poll_ready(
      &mut self,
      _cx: &mut Context<'_>,
      _parent: Parent<'_, u64>,
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
      Poll::Ready(Ok(()))
    }

    fn send(
      &mut self,
      parent: Parent<'_, u64>,
      _output: (u64, u64),
    ) -> Result<(), DownstreamClosed<(u64, u64)>> {
      lock(&self.events).push(T2Event::Output(*parent.origin()));
      Ok(())
    }

    fn settled(&mut self, parent: Parent<'_, u64>, fate: Fate) {
      lock(&self.events).push(T2Event::Settled(*parent.origin(), fate));
    }

    fn ended(&mut self, parent: Parent<'_, u64>, fate: Fate) {
      let _ = parent;
      lock(&self.events).push(T2Event::Ended(fate));
      if let Some(tx) = lock(&self.ended_tx).take() {
        let _ = tx.send(fate);
      }
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
      Poll::Ready(())
    }
  }

  #[derive(Clone)]
  struct BridgeDownstream {
    team2: keyed::Producer<u64, u64, Item, Ticket, Priority, Pull>,
    gave_up_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<bool>>>>,
  }

  impl Downstream<u64, (u64, u64)> for BridgeDownstream {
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

    fn ended(&mut self, _parent: Parent<'_, u64>, fate: Fate) {
      if !matches!(fate, Fate::Whole) {
        let found = self.team2.give_up(&Address::new(10_u64).under(1_u64));
        if let Some(tx) = lock(&self.gave_up_tx).take() {
          let _ = tx.send(found);
        }
      }
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
      Poll::Ready(())
    }
  }

  #[derive(Default)]
  struct TrackedStream {
    events: Option<Arc<Mutex<Vec<T2Event>>>>,
    dropped_tx: Option<std::sync::mpsc::Sender<()>>,
  }

  impl Drop for TrackedStream {
    fn drop(&mut self) {
      if let Some(events) = self.events.take() {
        lock(&events).push(T2Event::StateDropped);
      }
      if let Some(tx) = self.dropped_tx.take() {
        let _ = tx.send(());
      }
    }
  }

  struct T2Build {
    gate: SyncGate,
    entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    worked: Arc<Mutex<Vec<u64>>>,
    events: Arc<Mutex<Vec<T2Event>>>,
    dropped_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
  }

  struct T2Work {
    gate: SyncGate,
    entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    worked: Arc<Mutex<Vec<u64>>>,
    events: Arc<Mutex<Vec<T2Event>>>,
    dropped_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
  }

  impl Build for T2Build {
    type State = T2Work;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(T2Work {
        gate: self.gate.clone(),
        entered: Arc::clone(&self.entered),
        worked: Arc::clone(&self.worked),
        events: Arc::clone(&self.events),
        dropped_tx: Arc::clone(&self.dropped_tx),
      })
    }
  }

  impl Work for T2Work {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = TrackedStream;

    fn work(
      &mut self,
      stream: &mut Self::Stream,
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      if stream.events.is_none() {
        stream.events = Some(Arc::clone(&self.events));
        stream.dropped_tx = lock(&self.dropped_tx).take();
      }
      let id = turn.items()[0].id;
      lock(&self.worked).push(id);
      turn.emit(0, (id, 0)).expect("t2 emit");
      if id == 1 {
        if let Some(tx) = lock(&self.entered).take() {
          let _ = tx.send(());
        }
        self.gate.wait();
      }
      turn.answer(0, id).expect("t2 answer");
      Ok(())
    }
  }

  let log = Log::default();
  let t2_events = Arc::new(Mutex::new(Vec::new()));
  let t2_worked = Arc::new(Mutex::new(Vec::new()));
  let t2_gate = SyncGate::new();
  let mut t2_guard = OpenSyncOnDrop::new(t2_gate.clone());
  let (t2_entered_tx, t2_entered_rx) = std::sync::mpsc::channel();
  let (t2_dropped_tx, t2_dropped_rx) = std::sync::mpsc::channel();
  let (t2_ended_tx, t2_ended_rx) = std::sync::mpsc::channel();

  let opts2 = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    8,
    None,
  );
  let (team2, prod2) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts2,
    Partitioner::new(),
    Parts::new(
      T2Build {
        gate: t2_gate,
        entered: Arc::new(Mutex::new(Some(t2_entered_tx))),
        worked: Arc::clone(&t2_worked),
        events: Arc::clone(&t2_events),
        dropped_tx: Arc::new(Mutex::new(Some(t2_dropped_tx))),
      },
      Team2Downstream {
        events: Arc::clone(&t2_events),
        ended_tx: Arc::new(Mutex::new(Some(t2_ended_tx))),
      },
      EventLog::new(),
    ),
  )
  .await
  .expect("team 2 launch")
  .into_parts();

  let (gave_up_tx, gave_up_rx) = std::sync::mpsc::channel();
  let t1_build = FnBuild::new(|_| {
    Ok(FnWork::<(u64, u64)>::new(|turn| {
      let id = turn.items()[0].id;
      turn.give_up_stream();
      let _ = turn.answer(0, id);
      Ok(())
    }))
  });
  let opts1 = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    8,
    None,
  );
  let (team1, prod1) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts1,
    Partitioner::new(),
    Parts::new(
      t1_build,
      BridgeDownstream {
        team2: prod2.clone(),
        gave_up_tx: Arc::new(Mutex::new(Some(gave_up_tx))),
      },
      EventLog::new(),
    ),
  )
  .await
  .expect("team 1 launch")
  .into_parts();

  // Start team 2's stream (key 10, scope 1) and stall item 1 so items 2 and 3 sit queued behind it.
  let addr = Address::new(10_u64).under(1_u64);
  let (t2_1, s2_1) = Ticket::new(1, &log);
  prod2
    .reserve(&addr, Priority::Batch)
    .await
    .expect("t2 reserve 1")
    .send(Item::new(1), t2_1)
    .expect("t2 send 1");
  t2_entered_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("team 2 entered item 1");

  let (t2_2, s2_2) = Ticket::new(2, &log);
  prod2
    .reserve(&addr, Priority::Batch)
    .await
    .expect("t2 reserve 2")
    .send(Item::new(2), t2_2)
    .expect("t2 send 2");
  let (t2_3, s2_3) = Ticket::new(3, &log);
  prod2
    .reserve(&addr, Priority::Batch)
    .await
    .expect("t2 reserve 3")
    .send(Item::new(3), t2_3)
    .expect("t2 send 3");

  // Team 1 gives up its stream -> Team 1's downstream `ended` calls `team2.give_up`.
  let (t1_1, s1_1) = Ticket::new(101, &log);
  prod1
    .reserve(&addr, Priority::Batch)
    .await
    .expect("t1 reserve")
    .send(Item::new(101), t1_1)
    .expect("t1 send");
  assert!(
    gave_up_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("team 1's ended gave up team 2's stream"),
    "team 2's give_up must find the active stream"
  );

  // Release team 2's stalled item 1: queued items 2 and 3 must NOT be worked, state must drop
  // BEFORE scope 1 is released, and team 2 must emit `Ended` once after every output & mark.
  t2_guard.open();
  t2_dropped_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("team 2's stream state must drop before scope 1 is released");
  let t2_fate = t2_ended_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("team 2's stream emits ended");
  assert_eq!(t2_fate, Fate::GivenUp(OutcomeKind::Displaced));

  // Scope release comes AFTER the state drop was already observed.
  let _ = prod2.release(|&s| s == 1);

  drop(prod1);
  drop(prod2);
  let r1 = team1
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  let r2 = team2
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(r1.detached(), 0);
  assert_eq!(r2.detached(), 0);

  assert_eq!(s1_1.outcome(), Some(Ok(101)));
  assert_eq!(s2_1.outcome(), Some(Ok(1)));
  assert_eq!(
    s2_2.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::GivenUp)))
  );
  assert_eq!(
    s2_3.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::GivenUp)))
  );
  assert_eq!(
    *lock(&t2_worked),
    [1],
    "team 2 must not work items queued behind the give-up"
  );

  let evs = lock(&t2_events).clone();
  let ended_indices: Vec<usize> = evs
    .iter()
    .enumerate()
    .filter_map(|(i, e)| matches!(e, T2Event::Ended(_)).then_some(i))
    .collect();
  assert_eq!(
    ended_indices.len(),
    1,
    "team 2 must emit Ended once: {evs:?}"
  );
  let ended_idx = ended_indices[0];
  let last_output_or_mark = evs
    .iter()
    .enumerate()
    .filter_map(|(i, e)| matches!(e, T2Event::Output(_) | T2Event::Settled(..)).then_some(i))
    .max()
    .expect("team 2 logged outputs and marks");
  assert!(
    ended_idx > last_output_or_mark,
    "Ended ({ended_idx}) must follow every output and settled mark ({last_output_or_mark}): {evs:?}"
  );
  assert!(evs.contains(&T2Event::Output(1)));
  assert!(evs.contains(&T2Event::StateDropped));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn keyed_a_graceful_stop_finishes_each_open_stream_once() {
  struct FinishBuild {
    done_tx: std::sync::mpsc::Sender<u64>,
    finished: Arc<Mutex<Vec<u64>>>,
  }

  struct FinishWork {
    done_tx: std::sync::mpsc::Sender<u64>,
    finished: Arc<Mutex<Vec<u64>>>,
  }

  impl Build for FinishBuild {
    type State = FinishWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FinishWork {
        done_tx: self.done_tx.clone(),
        finished: Arc::clone(&self.finished),
      })
    }
  }

  impl Work for FinishWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = u64;

    fn work(
      &mut self,
      stream: &mut u64,
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      *stream = id;
      turn.answer(0, id).expect("answer succeeds");
      let _ = self.done_tx.send(id);
      Ok(())
    }

    fn finish(&mut self, stream: &mut u64, tail: &mut Tail<'_, Self::Output>) {
      lock(&self.finished).push(*stream);
      tail.emit((*stream, 1)).expect("tail emit succeeds");
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let finished = Arc::new(Mutex::new(Vec::new()));
  let (done_tx, done_rx) = std::sync::mpsc::channel();
  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    8,
    None,
  );
  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      FinishBuild {
        done_tx,
        finished: Arc::clone(&finished),
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();

  // Two open streams that worked an item, one whose last item came, and one given up.
  let mut stubs = Vec::new();
  for (key, id, ending) in [
    (1_u64, 10_u64, false),
    (2, 20, false),
    (3, 30, true),
    (4, 40, false),
  ] {
    let mut addr = Address::new(key);
    if ending {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
  }
  for _ in 0..4 {
    done_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item completes");
  }
  assert!(producer.give_up(&Address::new(4_u64)));

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!((report.finished(), report.detached()), (2, 0));
  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }

  let mut hooks = lock(&finished).clone();
  hooks.sort_unstable();
  assert_eq!(hooks, [10, 20]);

  let mut sent: Vec<_> = below.sent().into_iter().map(|(_, out)| out).collect();
  sent.sort_unstable();
  assert_eq!(sent, [(10, 1), (20, 1)]);

  let entries = log.entries();
  let tails: Vec<_> = entries
    .iter()
    .filter(|entry| matches!(entry, Entry::Tail(_)))
    .collect();
  assert_eq!(tails.len(), 2, "two tails total: {entries:?}");
  let stopped = Fate::GivenUp(OutcomeKind::Stopped);
  for origin in [10_u64, 20] {
    let tail = entries
      .iter()
      .position(|entry| matches!(entry, Entry::Tail(f) if f.origin == origin));
    let ended = entries.iter().position(
      |entry| matches!(entry, Entry::Ended(fate, f) if *fate == stopped && f.origin == origin),
    );
    assert!(
      matches!((tail, ended), (Some(tail), Some(ended)) if tail < ended),
      "tail stands before its stream's ended for item {origin}: {entries:?}"
    );
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_a_streams_items_are_answered_in_order_on_one_state() {
  static NEXT_STATE: AtomicUsize = AtomicUsize::new(1);

  struct StreamState {
    id: usize,
  }

  impl Default for StreamState {
    fn default() -> Self {
      Self {
        id: NEXT_STATE.fetch_add(1, Ordering::SeqCst),
      }
    }
  }

  struct OrderBuild {
    seen: Arc<Mutex<Vec<(usize, u64, bool)>>>,
    done_tx: std::sync::mpsc::Sender<u64>,
  }

  struct OrderWork {
    seen: Arc<Mutex<Vec<(usize, u64, bool)>>>,
    done_tx: std::sync::mpsc::Sender<u64>,
  }

  impl AsyncBuild for OrderBuild {
    type State = OrderWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(OrderWork {
        seen: Arc::clone(&self.seen),
        done_tx: self.done_tx.clone(),
      })
    }
  }

  impl AsyncWork for OrderWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = StreamState;

    async fn work(
      &mut self,
      stream: &mut Self::Stream,
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      let last = turn.is_last(0);
      lock(&self.seen).push((stream.id, id, last));
      turn.emit(0, (id, 0)).await.expect("emit succeeds");
      turn.answer(0, id).expect("answer succeeds");
      let _ = self.done_tx.send(id);
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let (done_tx, done_rx) = std::sync::mpsc::channel();
  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    8,
    None,
  );
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      OrderBuild {
        seen: Arc::clone(&seen),
        done_tx,
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed task launch succeeds")
  .into_parts();

  let mut stubs = Vec::new();
  for id in 1..=6_u64 {
    let mut addr = Address::new(10_u64);
    if id == 6 {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
  }
  for _ in 0..6 {
    done_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("stream 1 item completes");
  }

  let (t7, s7) = Ticket::new(7, &log);
  producer
    .reserve(&Address::new(10_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 7")
    .send(Item::new(7), t7)
    .expect("send 7");
  assert_eq!(
    done_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item 7 completes"),
    7
  );

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);

  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
  assert_eq!(s7.outcome(), Some(Ok(7)));

  let recorded = lock(&seen).clone();
  assert_eq!(recorded.len(), 7);
  let first_state = recorded[0].0;
  for (idx, &(state_id, id, last)) in recorded[..6].iter().enumerate() {
    assert_eq!(state_id, first_state, "all 6 items share one stream state");
    assert_eq!(id, u64::try_from(idx + 1).unwrap());
    assert_eq!(last, idx == 5);
  }
  assert_ne!(
    recorded[6].0, first_state,
    "next stream on same key gets a fresh state"
  );
  assert!(recorded[6].2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_a_keys_drop_runs_outside_the_tables_lock() {
  struct DropHook {
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    gate: SyncGate,
  }

  struct GatedKey {
    id: u64,
    hook: Option<Arc<DropHook>>,
  }

  impl PartialEq for GatedKey {
    fn eq(&self, other: &Self) -> bool {
      self.id == other.id
    }
  }

  impl Eq for GatedKey {}

  impl core::hash::Hash for GatedKey {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
      self.id.hash(state);
    }
  }

  impl Drop for GatedKey {
    fn drop(&mut self) {
      if let Some(hook) = self.hook.take() {
        if let Some(tx) = lock(&hook.entered).take() {
          let _ = tx.send(());
        }
        hook.gate.wait();
      }
    }
  }

  struct GateBuild(AsyncGate);
  struct GateWork(AsyncGate);

  impl AsyncBuild for GateBuild {
    type State = GateWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(GateWork(self.0.clone()))
    }
  }

  impl AsyncWork for GateWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      self.0.wait().await;
      let id = turn.items()[0].id;
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let work_gate = AsyncGate::new();
  let mut work_guard = OpenAsyncOnDrop::new(work_gate.clone());
  let drop_gate = SyncGate::new();
  let mut drop_guard = OpenSyncOnDrop::new(drop_gate.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();

  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    None,
  );
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, GatedKey, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(GateBuild(work_gate), below.edge(), EventLog::new()),
  )
  .await
  .expect("keyed task launch succeeds")
  .into_parts();

  let hook = Arc::new(DropHook {
    entered: Mutex::new(Some(entered_tx)),
    gate: drop_gate.clone(),
  });
  let (t1, s1) = Ticket::new(1, &log);
  {
    let addr1 = Address::new(GatedKey {
      id: 1,
      hook: Some(hook),
    })
    .ending();
    producer
      .reserve(&addr1, Priority::Batch)
      .await
      .expect("reserve 1")
      .send(Item::new(1), t1)
      .expect("send 1");
  }

  work_guard.open();
  entered_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("key 1's Drop entered");

  let producer2 = producer.clone();
  let (lookup_tx, lookup_rx) = std::sync::mpsc::channel();
  let helper = std::thread::spawn(move || {
    let addr2 = Address::new(GatedKey { id: 2, hook: None }).ending();
    let res = producer2.try_reserve(&addr2, Priority::Batch);
    let _ = lookup_tx.send(res.is_ok());
    drop(res);
  });

  let lookup_result = lookup_rx.recv_timeout(Duration::from_secs(5));
  drop_guard.open();
  helper.join().expect("helper thread joins");

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert_eq!(s1.outcome(), Some(Ok(1)));

  assert_eq!(
    lookup_result,
    Ok(true),
    "another key's lookup must go through while key 1's Drop waits on its gate"
  );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_an_unbuildable_queue_refuses_launch() {
  type Huge = [u64; 1 << 23];

  struct HugeBuild(Arc<AtomicUsize>);
  struct HugeWork;

  impl AsyncBuild for HugeBuild {
    type State = HugeWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      self.0.fetch_add(1, Ordering::SeqCst);
      Ok(HugeWork)
    }
  }

  impl AsyncWork for HugeWork {
    type Item = Huge;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let built = Arc::new(AtomicUsize::new(0));
  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    1 << 22,
    None,
  );
  let launched = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(HugeBuild(Arc::clone(&built)), below.edge(), EventLog::new()),
  )
  .await;

  match launched {
    Err(unstaffed) => {
      assert!(
        matches!(unstaffed.cause(), LaunchFailure::Queue),
        "expected LaunchFailure::Queue, got {:?}",
        unstaffed.cause()
      );
      assert_eq!(built.load(Ordering::SeqCst), 0);
    }
    Ok(staffed) => {
      let (team, producer) = staffed.into_parts();
      drop(producer);
      let _ = team
        .shutdown(Shutdown::Abort(Grace::after(Duration::ZERO)))
        .await;
      panic!("expected LaunchFailure::Queue for unbuildable queue depth, but launch succeeded");
    }
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_a_full_stream_holds_its_own_producer_alone() {
  struct HoldBuild {
    gate1: AsyncGate,
    entered_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    k2_tx: std::sync::mpsc::Sender<()>,
  }

  struct HoldWork {
    gate1: AsyncGate,
    entered_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    k2_tx: std::sync::mpsc::Sender<()>,
  }

  impl AsyncBuild for HoldBuild {
    type State = HoldWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(HoldWork {
        gate1: self.gate1.clone(),
        entered_tx: Arc::clone(&self.entered_tx),
        k2_tx: self.k2_tx.clone(),
      })
    }
  }

  impl AsyncWork for HoldWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      if id == 1 {
        if let Some(tx) = lock(&self.entered_tx).take() {
          let _ = tx.send(());
        }
        self.gate1.wait().await;
      }
      let _ = turn.answer(0, id);
      if id == 10 {
        let _ = self.k2_tx.send(());
      }
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let gate1 = AsyncGate::new();
  let mut guard1 = OpenAsyncOnDrop::new(gate1.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();
  let (k2_tx, k2_rx) = std::sync::mpsc::channel();

  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    1,
    None,
  );
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      HoldBuild {
        gate1,
        entered_tx: Arc::new(Mutex::new(Some(entered_tx))),
        k2_tx,
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed task launch succeeds")
  .into_parts();

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");
  entered_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("item 1 entered work");

  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2), t2)
    .expect("send 2");

  let (p3_done_tx, mut p3_done_rx) = tokio::sync::oneshot::channel();
  let prod_k1 = producer.clone();
  let (t3, s3) = Ticket::new(3, &log);
  let waiter = tokio::spawn(async move {
    let permit = prod_k1
      .reserve(&Address::new(1_u64).ending(), Priority::Batch)
      .await
      .expect("reserve 3 eventually succeeds");
    let _ = p3_done_tx.send(());
    permit.send(Item::new(3), t3).expect("send 3");
  });

  let (t10, s10) = Ticket::new(10, &log);
  producer
    .reserve(&Address::new(2_u64).ending(), Priority::Batch)
    .await
    .expect("reserve key 2 succeeds")
    .send(Item::new(10), t10)
    .expect("send key 2");
  k2_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("key 2 item 10 completes while key 1 is stalled");
  assert!(
    p3_done_rx.try_recv().is_err(),
    "key 1's producer must still be waiting while gate1 is closed"
  );

  guard1.open();
  waiter.await.expect("waiter joins");
  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(s3.outcome(), Some(Ok(3)));
  assert_eq!(s10.outcome(), Some(Ok(10)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_try_reserve_on_a_full_stream_leaves_nothing_behind() {
  static NEXT_STATE: AtomicUsize = AtomicUsize::new(1);

  struct TraceState(usize);

  impl Default for TraceState {
    fn default() -> Self {
      Self(NEXT_STATE.fetch_add(1, Ordering::SeqCst))
    }
  }

  struct FullBuild {
    gate: AsyncGate,
    entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    seen: Arc<Mutex<Vec<(usize, u64, bool)>>>,
  }

  struct FullWork {
    gate: AsyncGate,
    entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    seen: Arc<Mutex<Vec<(usize, u64, bool)>>>,
  }

  impl AsyncBuild for FullBuild {
    type State = FullWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FullWork {
        gate: self.gate.clone(),
        entered: Arc::clone(&self.entered),
        seen: Arc::clone(&self.seen),
      })
    }
  }

  impl AsyncWork for FullWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = TraceState;

    async fn work(
      &mut self,
      stream: &mut Self::Stream,
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      let last = turn.is_last(0);
      lock(&self.seen).push((stream.0, id, last));
      if id == 1 {
        if let Some(tx) = lock(&self.entered).take() {
          let _ = tx.send(());
        }
        self.gate.wait().await;
      }
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let gate = AsyncGate::new();
  let mut guard = OpenAsyncOnDrop::new(gate.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();
  let seen = Arc::new(Mutex::new(Vec::new()));

  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    1,
    None,
  );
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      FullBuild {
        gate,
        entered: Arc::new(Mutex::new(Some(entered_tx))),
        seen: Arc::clone(&seen),
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed task launch succeeds")
  .into_parts();

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");
  entered_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("item 1 entered");

  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2), t2)
    .expect("send 2");

  let res = producer.try_reserve(&Address::new(1_u64).ending(), Priority::Batch);
  assert!(
    matches!(res, Err(TryRefused::Full)),
    "try_reserve on full stream must return Full"
  );

  guard.open();

  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 3")
    .send(Item::new(3), t3)
    .expect("send 3");
  let (t4, s4) = Ticket::new(4, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 4")
    .send(Item::new(4), t4)
    .expect("send 4");

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(s3.outcome(), Some(Ok(3)));
  assert_eq!(s4.outcome(), Some(Ok(4)));

  let recorded = lock(&seen).clone();
  assert_eq!(recorded.len(), 4);
  let state0 = recorded[0].0;
  assert!(
    recorded.iter().all(|&(st, _, _)| st == state0),
    "dropped Full ending try_reserve must leave stream open on the same state: {recorded:?}"
  );
  assert!(!recorded[2].2);
  assert!(recorded[3].2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_panics_in_key_scope_and_placer_leave_the_table_working() {
  #[derive(Clone, Debug)]
  struct PanickyKey {
    id: u64,
    panic_hash: bool,
    panic_eq: bool,
    panic_place: bool,
  }

  impl PanickyKey {
    const fn good(id: u64) -> Self {
      Self {
        id,
        panic_hash: false,
        panic_eq: false,
        panic_place: false,
      }
    }
  }

  impl PartialEq for PanickyKey {
    fn eq(&self, other: &Self) -> bool {
      assert!(
        !self.panic_eq && !other.panic_eq,
        "key Eq panicked intentionally"
      );
      self.id == other.id
    }
  }

  impl Eq for PanickyKey {}

  impl core::hash::Hash for PanickyKey {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
      assert!(!self.panic_hash, "key Hash panicked intentionally");
      self.id.hash(state);
    }
  }

  #[derive(Clone, Debug)]
  struct PanickyScope {
    rank: u64,
    panic_ord: bool,
  }

  impl PartialEq for PanickyScope {
    fn eq(&self, other: &Self) -> bool {
      self.cmp(other) == core::cmp::Ordering::Equal
    }
  }

  impl Eq for PanickyScope {}

  impl PartialOrd for PanickyScope {
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
      Some(self.cmp(other))
    }
  }

  impl Ord for PanickyScope {
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
      assert!(
        !self.panic_ord && !other.panic_ord,
        "scope Ord panicked intentionally"
      );
      self.rank.cmp(&other.rank)
    }
  }

  struct PanickyPlacer;

  impl Placer<PanickyKey> for PanickyPlacer {
    fn place(&self, key: &PanickyKey, _members: &Members<'_>) -> Option<MemberIndex> {
      assert!(!key.panic_place, "placer panicked intentionally");
      None
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    None,
  );
  let (team, producer) =
    keyed::tasks::<_, _, Ticket, _, _, _, PanickyKey, PanickyScope, Movable, PanickyPlacer>(
      TokioRuntime,
      opts,
      Partitioner::new().with_placer(PanickyPlacer),
      Parts::new(async_answer_build(), below.edge(), EventLog::new()),
    )
    .await
    .expect("keyed task launch succeeds")
    .into_parts();

  let (t0, s0) = Ticket::new(100, &log);
  let seed_addr = Address::new(PanickyKey::good(1)).under(PanickyScope {
    rank: 1,
    panic_ord: false,
  });
  producer
    .reserve(&seed_addr, Priority::Batch)
    .await
    .expect("seed reserve")
    .send(Item::new(100), t0)
    .expect("seed send");

  let cases = [
    (
      "Hash",
      Address::new(PanickyKey {
        id: 1,
        panic_hash: true,
        panic_eq: false,
        panic_place: false,
      }),
    ),
    (
      "Eq",
      Address::new(PanickyKey {
        id: 1,
        panic_hash: false,
        panic_eq: true,
        panic_place: false,
      }),
    ),
    (
      "Ord",
      Address::new(PanickyKey::good(1)).under(PanickyScope {
        rank: 2,
        panic_ord: true,
      }),
    ),
    (
      "Placer",
      Address::new(PanickyKey {
        id: 2,
        panic_hash: false,
        panic_eq: false,
        panic_place: true,
      }),
    ),
  ];

  let mut stubs = vec![(100, s0)];
  for (id, (name, bad_addr)) in (1_u64..).zip(cases) {
    let p = producer.clone();
    let err = tokio::spawn(async move {
      let _ = p.reserve(&bad_addr, Priority::Batch).await;
    })
    .await
    .expect_err("panicking caller callback must unwind through reserve");
    assert!(
      err.is_panic(),
      "{name} panic must propagate as a task panic"
    );

    let (ticket, stub) = Ticket::new(id, &log);
    let good = Address::new(PanickyKey::good(10 + id)).ending();
    producer
      .reserve(&good, Priority::Batch)
      .await
      .expect("reserve after panic succeeds")
      .send(Item::new(id), ticket)
      .expect("send after panic succeeds");
    stubs.push((id, stub));
  }

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_snapshot_reads_stream_counts_and_lanes() {
  struct SnapBuild {
    gate: AsyncGate,
    entered_tx: std::sync::mpsc::Sender<u64>,
  }

  struct SnapWork {
    gate: AsyncGate,
    entered_tx: std::sync::mpsc::Sender<u64>,
  }

  impl AsyncBuild for SnapBuild {
    type State = SnapWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(SnapWork {
        gate: self.gate.clone(),
        entered_tx: self.entered_tx.clone(),
      })
    }
  }

  impl AsyncWork for SnapWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      if id == 1 || id == 3 {
        let _ = self.entered_tx.send(id);
        self.gate.wait().await;
      }
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let gate = AsyncGate::new();
  let mut guard = OpenAsyncOnDrop::new(gate.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();

  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    Some(2),
  );
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      SnapBuild { gate, entered_tx },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed task launch succeeds")
  .into_parts();

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");
  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(2_u64), Priority::Interactive)
    .await
    .expect("reserve 3")
    .send(Item::new(3), t3)
    .expect("send 3");
  for _ in 0..2 {
    entered_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("member entered turn");
  }

  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2), t2)
    .expect("send 2");
  let (t4, s4) = Ticket::new(4, &log);
  producer
    .reserve(&Address::new(2_u64).ending(), Priority::Interactive)
    .await
    .expect("reserve 4")
    .send(Item::new(4), t4)
    .expect("send 4");

  let capped = producer
    .reserve(&Address::new(3_u64), Priority::Batch)
    .await;
  assert!(matches!(
    capped,
    Err(Refused::Displaced(Displacement::Capped))
  ));

  producer.live().set_max_streams(Some(nz(3)));
  let (t5, s5) = Ticket::new(5, &log);
  producer
    .reserve(&Address::new(4_u64).ending(), Priority::Batch)
    .await
    .expect("reserve key 4")
    .send(Item::new(5), t5)
    .expect("send key 4");

  let snap = team.snapshot();
  assert_eq!(snap.open_streams(), 3);
  assert_eq!(snap.unassigned(), 1);
  assert_eq!(snap.tombstones(), 1);
  assert_eq!(snap.tracked_keys(), 4);
  assert_eq!(snap.lanes()[Priority::Interactive.index()].queued(), 1);
  assert_eq!(snap.lanes()[Priority::Batch.index()].queued(), 2);

  guard.open();
  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  for (id, stub) in [(1, s1), (2, s2), (3, s3), (4, s4), (5, s5)] {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_live_options_take_effect() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    Some(1),
  );
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(async_answer_build(), below.edge(), EventLog::new()),
  )
  .await
  .expect("keyed task launch succeeds")
  .into_parts();

  let live = producer.live();
  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");

  assert!(matches!(
    producer
      .reserve(&Address::new(2_u64).ending(), Priority::Batch)
      .await,
    Err(Refused::Displaced(Displacement::Capped))
  ));

  live.set_max_streams(Some(nz(2)));
  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(2_u64), Priority::Batch)
    .await
    .expect("reserve 2 after raising cap")
    .send(Item::new(2), t2)
    .expect("send 2");

  live.set_max_streams(None);
  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(3_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 3 after removing cap")
    .send(Item::new(3), t3)
    .expect("send 3");

  live.set_stall_timeout(Limit::After(Duration::from_secs(30)));
  wait_until_async(
    || team.snapshot().stall_timeout().value() == Limit::After(Duration::from_secs(30)),
    "live stall timeout reflected in snapshot",
  )
  .await;

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(s3.outcome(), Some(Ok(3)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_a_dropped_launch_stops_cleanly() {
  struct GatedBuild {
    entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    gate: AsyncGate,
  }

  impl AsyncBuild for GatedBuild {
    type State = super::AsyncAnswerWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      if let Some(tx) = lock(&self.entered).take() {
        let _ = tx.send(());
      }
      self.gate.wait().await;
      Ok(super::AsyncAnswerWork)
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let build_gate = AsyncGate::new();
  let mut build_guard = OpenAsyncOnDrop::new(build_gate.clone());
  let (entered_tx, entered_rx) = std::sync::mpsc::channel();
  let (stopped_tx, stopped_rx) = std::sync::mpsc::channel();
  let observer = EventLog::new();
  let stopped_slot = Arc::new(Mutex::new(Some(stopped_tx)));
  observer.on_event(move |event| {
    if matches!(event, Event::Stopped(_))
      && let Some(tx) = lock(&stopped_slot).take()
    {
      let _ = tx.send(());
    }
  });

  let opts = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    4,
    None,
  );
  {
    let mut pending_launch = pin!(
      keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
        TokioRuntime,
        opts,
        Partitioner::new(),
        Parts::new(
          GatedBuild {
            entered: Arc::new(Mutex::new(Some(entered_tx))),
            gate: build_gate,
          },
          below.edge(),
          observer.clone(),
        ),
      )
    );
    let pending = poll_fn(|cx| Poll::Ready(pending_launch.as_mut().poll(cx).is_pending())).await;
    assert!(pending, "launch stays pending while build waits on gate");
    entered_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("member entered build");
  }

  build_guard.open();
  stopped_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("dropped keyed task launch stops cleanly");
  assert!(observer.has_stopped());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_a_doom_crosses_two_teams_in_order() {
  #[derive(Debug, Clone, PartialEq, Eq)]
  enum T2Event {
    Output(u64),
    Settled(u64, Fate),
    Ended(Fate),
    StateDropped,
  }

  #[derive(Clone)]
  struct Team2Downstream {
    events: Arc<Mutex<Vec<T2Event>>>,
    ended_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<Fate>>>>,
  }

  impl Downstream<u64, (u64, u64)> for Team2Downstream {
    fn poll_ready(
      &mut self,
      _cx: &mut Context<'_>,
      _parent: Parent<'_, u64>,
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
      Poll::Ready(Ok(()))
    }

    fn send(
      &mut self,
      parent: Parent<'_, u64>,
      _output: (u64, u64),
    ) -> Result<(), DownstreamClosed<(u64, u64)>> {
      lock(&self.events).push(T2Event::Output(*parent.origin()));
      Ok(())
    }

    fn settled(&mut self, parent: Parent<'_, u64>, fate: Fate) {
      lock(&self.events).push(T2Event::Settled(*parent.origin(), fate));
    }

    fn ended(&mut self, parent: Parent<'_, u64>, fate: Fate) {
      let _ = parent;
      lock(&self.events).push(T2Event::Ended(fate));
      if let Some(tx) = lock(&self.ended_tx).take() {
        let _ = tx.send(fate);
      }
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
      Poll::Ready(())
    }
  }

  #[derive(Clone)]
  struct BridgeDownstream {
    team2: keyed::Producer<u64, u64, Item, Ticket, Priority, Pull>,
    gave_up_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<bool>>>>,
  }

  impl Downstream<u64, (u64, u64)> for BridgeDownstream {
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

    fn ended(&mut self, _parent: Parent<'_, u64>, fate: Fate) {
      if !matches!(fate, Fate::Whole) {
        let found = self.team2.give_up(&Address::new(10_u64).under(1_u64));
        if let Some(tx) = lock(&self.gave_up_tx).take() {
          let _ = tx.send(found);
        }
      }
    }

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
      Poll::Ready(())
    }
  }

  #[derive(Default)]
  struct TrackedStream {
    events: Option<Arc<Mutex<Vec<T2Event>>>>,
    dropped_tx: Option<std::sync::mpsc::Sender<()>>,
  }

  impl Drop for TrackedStream {
    fn drop(&mut self) {
      if let Some(events) = self.events.take() {
        lock(&events).push(T2Event::StateDropped);
      }
      if let Some(tx) = self.dropped_tx.take() {
        let _ = tx.send(());
      }
    }
  }

  struct T2Build {
    gate: AsyncGate,
    entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    worked: Arc<Mutex<Vec<u64>>>,
    events: Arc<Mutex<Vec<T2Event>>>,
    dropped_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
  }

  struct T2Work {
    gate: AsyncGate,
    entered: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    worked: Arc<Mutex<Vec<u64>>>,
    events: Arc<Mutex<Vec<T2Event>>>,
    dropped_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
  }

  impl AsyncBuild for T2Build {
    type State = T2Work;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(T2Work {
        gate: self.gate.clone(),
        entered: Arc::clone(&self.entered),
        worked: Arc::clone(&self.worked),
        events: Arc::clone(&self.events),
        dropped_tx: Arc::clone(&self.dropped_tx),
      })
    }
  }

  impl AsyncWork for T2Work {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = TrackedStream;

    async fn work(
      &mut self,
      stream: &mut Self::Stream,
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      if stream.events.is_none() {
        stream.events = Some(Arc::clone(&self.events));
        stream.dropped_tx = lock(&self.dropped_tx).take();
      }
      let id = turn.items()[0].id;
      lock(&self.worked).push(id);
      turn.emit(0, (id, 0)).await.expect("t2 emit");
      if id == 1 {
        if let Some(tx) = lock(&self.entered).take() {
          let _ = tx.send(());
        }
        self.gate.wait().await;
      }
      turn.answer(0, id).expect("t2 answer");
      Ok(())
    }
  }

  struct T1Build;
  struct T1Work;

  impl AsyncBuild for T1Build {
    type State = T1Work;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(T1Work)
    }
  }

  impl AsyncWork for T1Work {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      turn.give_up_stream();
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let log = Log::default();
  let t2_events = Arc::new(Mutex::new(Vec::new()));
  let t2_worked = Arc::new(Mutex::new(Vec::new()));
  let t2_gate = AsyncGate::new();
  let mut t2_guard = OpenAsyncOnDrop::new(t2_gate.clone());
  let (t2_entered_tx, t2_entered_rx) = std::sync::mpsc::channel();
  let (t2_dropped_tx, t2_dropped_rx) = std::sync::mpsc::channel();
  let (t2_ended_tx, t2_ended_rx) = std::sync::mpsc::channel();

  let opts2 = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    8,
    None,
  );
  let (team2, prod2) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts2,
    Partitioner::new(),
    Parts::new(
      T2Build {
        gate: t2_gate,
        entered: Arc::new(Mutex::new(Some(t2_entered_tx))),
        worked: Arc::clone(&t2_worked),
        events: Arc::clone(&t2_events),
        dropped_tx: Arc::new(Mutex::new(Some(t2_dropped_tx))),
      },
      Team2Downstream {
        events: Arc::clone(&t2_events),
        ended_tx: Arc::new(Mutex::new(Some(t2_ended_tx))),
      },
      EventLog::new(),
    ),
  )
  .await
  .expect("team 2 launch")
  .into_parts();

  let (gave_up_tx, gave_up_rx) = std::sync::mpsc::channel();
  let opts1 = resolve_keyed_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    8,
    None,
  );
  let (team1, prod1) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts1,
    Partitioner::new(),
    Parts::new(
      T1Build,
      BridgeDownstream {
        team2: prod2.clone(),
        gave_up_tx: Arc::new(Mutex::new(Some(gave_up_tx))),
      },
      EventLog::new(),
    ),
  )
  .await
  .expect("team 1 launch")
  .into_parts();

  let addr = Address::new(10_u64).under(1_u64);
  let (t2_1, s2_1) = Ticket::new(1, &log);
  prod2
    .reserve(&addr, Priority::Batch)
    .await
    .expect("t2 reserve 1")
    .send(Item::new(1), t2_1)
    .expect("t2 send 1");
  t2_entered_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("team 2 entered item 1");

  let (t2_2, s2_2) = Ticket::new(2, &log);
  prod2
    .reserve(&addr, Priority::Batch)
    .await
    .expect("t2 reserve 2")
    .send(Item::new(2), t2_2)
    .expect("t2 send 2");
  let (t2_3, s2_3) = Ticket::new(3, &log);
  prod2
    .reserve(&addr, Priority::Batch)
    .await
    .expect("t2 reserve 3")
    .send(Item::new(3), t2_3)
    .expect("t2 send 3");

  let (t1_1, s1_1) = Ticket::new(101, &log);
  prod1
    .reserve(&addr, Priority::Batch)
    .await
    .expect("t1 reserve")
    .send(Item::new(101), t1_1)
    .expect("t1 send");
  assert!(
    gave_up_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("team 1's ended gave up team 2's stream"),
    "team 2's give_up must find the active stream"
  );

  t2_guard.open();
  t2_dropped_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("team 2's stream state must drop before scope 1 is released");
  let t2_fate = t2_ended_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("team 2's stream emits ended");
  assert_eq!(t2_fate, Fate::GivenUp(OutcomeKind::Displaced));

  let _ = prod2.release(|&s| s == 1);

  drop(prod1);
  drop(prod2);
  let r1 = team1
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  let r2 = team2
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(r1.detached(), 0);
  assert_eq!(r2.detached(), 0);

  assert_eq!(s1_1.outcome(), Some(Ok(101)));
  assert_eq!(s2_1.outcome(), Some(Ok(1)));
  assert_eq!(
    s2_2.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::GivenUp)))
  );
  assert_eq!(
    s2_3.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::GivenUp)))
  );
  assert_eq!(
    *lock(&t2_worked),
    [1],
    "team 2 must not work items queued behind the give-up"
  );

  let evs = lock(&t2_events).clone();
  let ended_indices: Vec<usize> = evs
    .iter()
    .enumerate()
    .filter_map(|(i, e)| matches!(e, T2Event::Ended(_)).then_some(i))
    .collect();
  assert_eq!(
    ended_indices.len(),
    1,
    "team 2 must emit Ended once: {evs:?}"
  );
  let ended_idx = ended_indices[0];
  let last_output_or_mark = evs
    .iter()
    .enumerate()
    .filter_map(|(i, e)| matches!(e, T2Event::Output(_) | T2Event::Settled(..)).then_some(i))
    .max()
    .expect("team 2 logged outputs and marks");
  assert!(
    ended_idx > last_output_or_mark,
    "Ended ({ended_idx}) must follow every output and settled mark ({last_output_or_mark}): {evs:?}"
  );
  assert!(evs.contains(&T2Event::Output(1)));
  assert!(evs.contains(&T2Event::StateDropped));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_a_pinned_streams_state_stays_with_its_task() {
  static NEXT_STATE: AtomicUsize = AtomicUsize::new(1);

  struct PinnedState {
    id: usize,
  }

  impl Default for PinnedState {
    fn default() -> Self {
      Self {
        id: NEXT_STATE.fetch_add(1, Ordering::SeqCst),
      }
    }
  }

  struct PinnedBuild {
    gate1: AsyncGate,
    entered1: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    seen: Arc<Mutex<Vec<(u64, usize, Member)>>>,
    done_tx: std::sync::mpsc::Sender<u64>,
  }

  struct PinnedWork {
    member: Member,
    gate1: AsyncGate,
    entered1: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    seen: Arc<Mutex<Vec<(u64, usize, Member)>>>,
    done_tx: std::sync::mpsc::Sender<u64>,
  }

  impl AsyncBuild for PinnedBuild {
    type State = PinnedWork;
    type Error = core::convert::Infallible;

    async fn build(&self, member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(PinnedWork {
        member,
        gate1: self.gate1.clone(),
        entered1: Arc::clone(&self.entered1),
        seen: Arc::clone(&self.seen),
        done_tx: self.done_tx.clone(),
      })
    }
  }

  impl AsyncWork for PinnedWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = PinnedState;

    async fn work(
      &mut self,
      stream: &mut Self::Stream,
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      lock(&self.seen).push((id, stream.id, self.member));
      if id == 1 {
        if let Some(tx) = lock(&self.entered1).take() {
          let _ = tx.send(());
        }
        self.gate1.wait().await;
      }
      turn.answer(0, id).expect("answer succeeds");
      let _ = self.done_tx.send(id);
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let gate1 = AsyncGate::new();
  let mut guard1 = OpenAsyncOnDrop::new(gate1.clone());
  let (entered1_tx, entered1_rx) = std::sync::mpsc::channel();
  let (done_tx, done_rx) = std::sync::mpsc::channel();
  let seen = Arc::new(Mutex::new(Vec::new()));

  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    8,
    None,
  );
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Pinned, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new().pinned(),
    Parts::new(
      PinnedBuild {
        gate1,
        entered1: Arc::new(Mutex::new(Some(entered1_tx))),
        seen: Arc::clone(&seen),
        done_tx,
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("pinned keyed task launch succeeds")
  .into_parts();

  // Hold one task on key 10 item 1 so the other task takes key 20 item 2.
  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(10_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");
  entered1_rx
    .recv_timeout(Duration::from_secs(10))
    .expect("task A entered key 10");

  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(20_u64), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2), t2)
    .expect("send 2");
  assert_eq!(
    done_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("task B finished key 20 item 2"),
    2
  );

  // Release task A, then alternate items across both streams until each ends.
  guard1.open();
  assert_eq!(
    done_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("task A finished key 10 item 1"),
    1
  );

  let mut stubs = vec![(1, s1), (2, s2)];
  for &(id, key, ends) in &[
    (3_u64, 10_u64, false),
    (4, 20, false),
    (5, 10, false),
    (6, 20, false),
    (7, 10, true),
    (8, 20, true),
  ] {
    let mut addr = Address::new(key);
    if ends {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
    assert_eq!(
      done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("interleaved item completes"),
      id
    );
  }

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }

  let recorded = lock(&seen).clone();
  let s10: Vec<_> = recorded
    .iter()
    .copied()
    .filter(|&(id, ..)| id % 2 == 1)
    .collect();
  let s20: Vec<_> = recorded
    .iter()
    .copied()
    .filter(|&(id, ..)| id % 2 == 0)
    .collect();
  assert_eq!(
    s10.iter().map(|&(id, ..)| id).collect::<Vec<_>>(),
    [1, 3, 5, 7]
  );
  assert_eq!(
    s20.iter().map(|&(id, ..)| id).collect::<Vec<_>>(),
    [2, 4, 6, 8]
  );

  let (_, state10, member10) = s10[0];
  let (_, state20, member20) = s20[0];
  assert_ne!(state10, state20, "two streams must have distinct states");
  assert_ne!(member10, member20, "two streams must sit on distinct tasks");
  assert!(
    s10.iter().all(|&(_, st, m)| st == state10 && m == member10),
    "key 10's stream must stay on its task and state: {s10:?}"
  );
  assert!(
    s20.iter().all(|&(_, st, m)| st == state20 && m == member20),
    "key 20's stream must stay on its task and state: {s20:?}"
  );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_a_graceful_stop_finishes_each_open_stream_once() {
  struct FinishBuild {
    done_tx: std::sync::mpsc::Sender<u64>,
    finished: Arc<Mutex<Vec<u64>>>,
  }

  struct FinishWork {
    done_tx: std::sync::mpsc::Sender<u64>,
    finished: Arc<Mutex<Vec<u64>>>,
  }

  impl AsyncBuild for FinishBuild {
    type State = FinishWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FinishWork {
        done_tx: self.done_tx.clone(),
        finished: Arc::clone(&self.finished),
      })
    }
  }

  impl AsyncWork for FinishWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = u64;

    async fn work(
      &mut self,
      stream: &mut u64,
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      *stream = id;
      turn.answer(0, id).expect("answer succeeds");
      let _ = self.done_tx.send(id);
      Ok(())
    }

    async fn finish(&mut self, stream: &mut u64, tail: &mut AsyncTail<'_, Self::Output>) {
      lock(&self.finished).push(*stream);
      tail.emit((*stream, 1)).await.expect("tail emit succeeds");
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let finished = Arc::new(Mutex::new(Vec::new()));
  let (done_tx, done_rx) = std::sync::mpsc::channel();
  let opts = resolve_keyed_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_sample_period(Duration::from_millis(20)),
    8,
    None,
  );
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      FinishBuild {
        done_tx,
        finished: Arc::clone(&finished),
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed task launch succeeds")
  .into_parts();

  // Two open streams that worked an item, one whose last item came, and one given up.
  let mut stubs = Vec::new();
  for (key, id, ending) in [
    (1_u64, 10_u64, false),
    (2, 20, false),
    (3, 30, true),
    (4, 40, false),
  ] {
    let mut addr = Address::new(key);
    if ending {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
  }
  for _ in 0..4 {
    done_rx
      .recv_timeout(Duration::from_secs(10))
      .expect("item completes");
  }
  assert!(producer.give_up(&Address::new(4_u64)));

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!((report.finished(), report.detached()), (2, 0));
  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }

  let mut hooks = lock(&finished).clone();
  hooks.sort_unstable();
  assert_eq!(hooks, [10, 20]);

  let mut sent: Vec<_> = below.sent().into_iter().map(|(_, out)| out).collect();
  sent.sort_unstable();
  assert_eq!(sent, [(10, 1), (20, 1)]);

  let entries = log.entries();
  let tails: Vec<_> = entries
    .iter()
    .filter(|entry| matches!(entry, Entry::Tail(_)))
    .collect();
  assert_eq!(tails.len(), 2, "two tails total: {entries:?}");
  let stopped = Fate::GivenUp(OutcomeKind::Stopped);
  for origin in [10_u64, 20] {
    let tail = entries
      .iter()
      .position(|entry| matches!(entry, Entry::Tail(f) if f.origin == origin));
    let ended = entries.iter().position(
      |entry| matches!(entry, Entry::Ended(fate, f) if *fate == stopped && f.origin == origin),
    );
    assert!(
      matches!((tail, ended), (Some(tail), Some(ended)) if tail < ended),
      "tail stands before its stream's ended for item {origin}: {entries:?}"
    );
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn pipelined_one_stream_is_prepared_by_two_threads() {
  /// Recorded `(item_id, prepared_result, is_last)` entries seen by `advance`.
  type AdvancedLog = Arc<Mutex<Vec<(u64, Result<u64, &'static str>, bool)>>>;

  struct TwoBuild {
    gate0: crate::test_util::Gate,
    gate1: crate::test_util::Gate,
    gated: Arc<Mutex<Vec<(u64, std::thread::ThreadId)>>>,
    advanced: AdvancedLog,
  }

  struct TwoWork {
    gate0: crate::test_util::Gate,
    gate1: crate::test_util::Gate,
    gated: Arc<Mutex<Vec<(u64, std::thread::ThreadId)>>>,
    advanced: AdvancedLog,
  }

  impl Build for TwoBuild {
    type State = TwoWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(TwoWork {
        gate0: self.gate0.clone(),
        gate1: self.gate1.clone(),
        gated: Arc::clone(&self.gated),
        advanced: Arc::clone(&self.advanced),
      })
    }
  }

  impl Pipelined for TwoWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = Vec<u64>;
    type Prepared = u64;

    fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      if item.id == 0 {
        lock(&self.gated).push((0, std::thread::current().id()));
        self.gate0.wait();
      } else if item.id == 1 {
        lock(&self.gated).push((1, std::thread::current().id()));
        self.gate1.wait();
      }
      Ok(item.id * 10)
    }

    fn advance(
      &mut self,
      stream: &mut Self::Stream,
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.item().id;
      let last = turn.is_last();
      stream.push(id);
      lock(&self.advanced).push((id, prepared, last));
      let val = prepared.unwrap_or(u64::MAX);
      let _ = turn.emit((id, val));
      let _ = turn.answer(id);
      Ok(())
    }
  }

  let stepper = Stepper::install(41);
  let gate0 = stepper.gate();
  let mut guard0 = OpenOnDrop::new(gate0.clone());
  let gate1 = stepper.gate();
  let mut guard1 = OpenOnDrop::new(gate1.clone());
  let gated = Arc::new(Mutex::new(Vec::new()));
  let advanced = Arc::new(Mutex::new(Vec::new()));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(64, &log);
  let observer = EventLog::new();

  let opts = resolve_pipelined_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited),
    64,
    Some(4),
    None,
  );
  let (team, producer) = pipelined::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      TwoBuild {
        gate0,
        gate1,
        gated: Arc::clone(&gated),
        advanced: Arc::clone(&advanced),
      },
      below.edge(),
      observer.clone(),
    )
    .with_stepper(&stepper),
  )
  .await
  .expect("pipelined launch succeeds")
  .into_parts();

  let mut stubs = Vec::with_capacity(40);
  for id in 0..40_u64 {
    let mut addr = Address::new(10_u64);
    if id == 39 {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
  }

  // Wait for both prepare gates to be reached before opening either.
  settle().await;
  let at_gates = lock(&gated).clone();
  guard0.open();
  guard1.open();
  settle().await;

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  assert_eq!(
    at_gates.len(),
    2,
    "items 0 and 1 must both enter prepare before either gate opens: {at_gates:?}"
  );
  assert_ne!(
    at_gates[0].1, at_gates[1].1,
    "items 0 and 1 must prepare on two distinct threads"
  );

  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)), "item {id}");
  }
  let adv = lock(&advanced).clone();
  assert_eq!(adv.len(), 40);
  for (idx, &(id, prepared, last)) in adv.iter().enumerate() {
    let expected = u64::try_from(idx).unwrap();
    assert_eq!(id, expected);
    assert_eq!(prepared, Ok(expected * 10));
    assert_eq!(last, idx == 39);
  }
  let sent_values: Vec<(u64, u64)> = below.sent().into_iter().map(|(_, out)| out).collect();
  let expected_sent: Vec<(u64, u64)> = (0..40_u64).map(|id| (id, id * 10)).collect();
  assert_eq!(sent_values, expected_sent);

  let entries = log.entries();
  let ended: Vec<(usize, Fate)> = entries
    .iter()
    .enumerate()
    .filter_map(|(i, e)| match e {
      Entry::Ended(fate, _) => Some((i, *fate)),
      _ => None,
    })
    .collect();
  assert_eq!(ended.len(), 1, "one ended mark: {ended:?}");
  assert_eq!(ended[0].1, Fate::Whole);
  let last_out = entries
    .iter()
    .enumerate()
    .filter_map(|(i, e)| matches!(e, Entry::Sent(_)).then_some(i))
    .max()
    .expect("outputs logged");
  assert!(ended[0].0 > last_out, "ended follows every output");
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn pipelined_what_crosses_need_be_send_alone() {
  use core::cell::Cell;
  use std::rc::Rc;

  // Send + !Sync item.
  struct LocalItem {
    id: Cell<u64>,
  }

  // Send + !Sync fault.
  struct LocalFault {
    code: Cell<u64>,
  }

  impl core::fmt::Display for LocalFault {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
      write!(f, "fault {}", self.code.get())
    }
  }

  // !Send + !Sync stream state (allowed on a Pinned pipelined team).
  #[derive(Default)]
  struct LocalStream {
    seen: Rc<Cell<u64>>,
  }

  struct LocalClaim {
    id: u64,
    slot: Arc<Mutex<Option<Outcome<u64, u64>>>>,
  }

  impl Claim for LocalClaim {
    type Answer = u64;
    type Fault = LocalFault;
    type Origin = u64;

    fn origin(&self) -> u64 {
      self.id
    }

    fn is_withdrawn(&self) -> bool {
      false
    }

    fn settle(self, outcome: Outcome<Self::Answer, Self::Fault>) {
      let mapped = match outcome {
        Outcome::Answered(a) => Outcome::Answered(a),
        Outcome::Unanswered(u) => Outcome::Unanswered(match u {
          Unanswered::Faulted(f) => Unanswered::Faulted(Arc::new(f.code.get())),
          Unanswered::Forgotten => Unanswered::Forgotten,
          Unanswered::Withdrawn => Unanswered::Withdrawn,
          Unanswered::Quarantined(l) => Unanswered::Quarantined(l),
          Unanswered::Blamed(l) => Unanswered::Blamed(l),
          Unanswered::Displaced(d) => Unanswered::Displaced(d),
          Unanswered::Stopped(s) => Unanswered::Stopped(s),
          Unanswered::Stranded(d) => Unanswered::Stranded(d),
          Unanswered::Dropped => Unanswered::Dropped,
        }),
      };
      *lock(&self.slot) = Some(mapped);
    }
  }

  struct Records {
    owner_tid: Option<std::thread::ThreadId>,
    prep1_tid: Option<std::thread::ThreadId>,
    adv1_tid: Option<std::thread::ThreadId>,
    adv1_fault: Option<u64>,
    final_seen: u64,
  }

  struct LocalBuild {
    gate0: crate::test_util::Gate,
    records: Arc<Mutex<Records>>,
  }

  struct LocalWork {
    gate0: crate::test_util::Gate,
    records: Arc<Mutex<Records>>,
  }

  impl Build for LocalBuild {
    type State = LocalWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(LocalWork {
        gate0: self.gate0.clone(),
        records: Arc::clone(&self.records),
      })
    }
  }

  impl Pipelined for LocalWork {
    type Item = LocalItem;
    type Output = core::convert::Infallible;
    type Answer = u64;
    type Fault = LocalFault;
    type Stream = LocalStream;
    type Prepared = u64;

    fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      let id = item.id.get();
      if id == 1 {
        lock(&self.records).prep1_tid = Some(std::thread::current().id());
        return Err(Fault::Recoverable(LocalFault {
          code: Cell::new(77),
        }));
      }
      Ok(id)
    }

    fn advance(
      &mut self,
      stream: &mut Self::Stream,
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.item().id.get();
      let count = stream.seen.get() + 1;
      stream.seen.set(count);
      if id == 0 {
        lock(&self.records).owner_tid = Some(std::thread::current().id());
        self.gate0.wait();
        let _ = turn.answer(0);
      } else {
        let mut rec = lock(&self.records);
        rec.adv1_tid = Some(std::thread::current().id());
        rec.adv1_fault = prepared.err().map(|f| f.code.get());
        rec.final_seen = count;
        let _ = turn.answer(id);
      }
      Ok(())
    }
  }

  let stepper = Stepper::install(42);
  let gate0 = stepper.gate();
  let mut guard0 = OpenOnDrop::new(gate0.clone());
  let records = Arc::new(Mutex::new(Records {
    owner_tid: None,
    prep1_tid: None,
    adv1_tid: None,
    adv1_fault: None,
    final_seen: 0,
  }));

  let opts = resolve_pipelined_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited),
    4,
    Some(2),
    None,
  );
  let (team, producer) = pipelined::threads::<_, _, LocalClaim, _, _, _, u64, u64, Pinned, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new().pinned(),
    Parts::new(
      LocalBuild {
        gate0,
        records: Arc::clone(&records),
      },
      (),
      EventLog::new(),
    )
    .with_stepper(&stepper),
  )
  .await
  .expect("pinned pipelined launch succeeds")
  .into_parts();

  let out0 = Arc::new(Mutex::new(None));
  let out1 = Arc::new(Mutex::new(None));

  // Send item 0 and hold its owner thread at gate0 in advance.
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 0")
    .send(
      LocalItem { id: Cell::new(0) },
      LocalClaim {
        id: 0,
        slot: Arc::clone(&out0),
      },
    )
    .expect("send 0");
  settle().await;

  // While the owner thread waits at gate0, the other thread prepares item 1 and returns LocalFault.
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(
      LocalItem { id: Cell::new(1) },
      LocalClaim {
        id: 1,
        slot: Arc::clone(&out1),
      },
    )
    .expect("send 1");
  settle().await;

  guard0.open();
  settle().await;

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  let rec = lock(&records);
  assert!(rec.owner_tid.is_some());
  assert!(rec.prep1_tid.is_some());
  assert_eq!(
    rec.adv1_tid, rec.owner_tid,
    "pinned stream stays on its owner thread"
  );
  assert_ne!(
    rec.prep1_tid, rec.adv1_tid,
    "fault raised on one thread must be read by advance on another"
  );
  assert_eq!(rec.adv1_fault, Some(77));
  assert_eq!(rec.final_seen, 2);
  assert!(matches!(*lock(&out0), Some(Outcome::Answered(0))));
  assert!(matches!(*lock(&out1), Some(Outcome::Answered(1))));
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn pipelined_a_snapshot_reads_its_windows() {
  struct SnapBuild {
    adv_gate: crate::test_util::Gate,
    prep_gate_a: crate::test_util::Gate,
    prep_gate_b: crate::test_util::Gate,
  }

  struct SnapWork {
    adv_gate: crate::test_util::Gate,
    prep_gate_a: crate::test_util::Gate,
    prep_gate_b: crate::test_util::Gate,
  }

  impl Build for SnapBuild {
    type State = SnapWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(SnapWork {
        adv_gate: self.adv_gate.clone(),
        prep_gate_a: self.prep_gate_a.clone(),
        prep_gate_b: self.prep_gate_b.clone(),
      })
    }
  }

  impl Pipelined for SnapWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      if item.id == 3 {
        self.prep_gate_a.wait();
      } else if item.id == 10 {
        self.prep_gate_b.wait();
      }
      Ok(item.id)
    }

    fn advance(
      &mut self,
      _stream: &mut (),
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.item().id;
      if id == 0 {
        self.adv_gate.wait();
      }
      let _ = turn.answer(prepared.unwrap_or(id));
      Ok(())
    }
  }

  let stepper = Stepper::install(43);
  let adv_gate = stepper.gate();
  let mut adv_guard = OpenOnDrop::new(adv_gate.clone());
  let prep_gate_a = stepper.gate();
  let mut prep_guard_a = OpenOnDrop::new(prep_gate_a.clone());
  let prep_gate_b = stepper.gate();
  let mut prep_guard_b = OpenOnDrop::new(prep_gate_b.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);

  let opts = resolve_pipelined_opts(
    team_opts(3, Limit::Unlimited, Limit::Unlimited),
    8,
    Some(4),
    None,
  );
  let (team, producer) = pipelined::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      SnapBuild {
        adv_gate,
        prep_gate_a,
        prep_gate_b,
      },
      below.edge(),
      EventLog::new(),
    )
    .with_stepper(&stepper),
  )
  .await
  .expect("pipelined launch succeeds")
  .into_parts();

  let mut stubs = Vec::new();
  let send = |addr: Address<u64, u64>, id: u64| {
    let prod = producer.clone();
    let (ticket, stub) = Ticket::new(id, &log);
    async move {
      prod
        .reserve(&addr, Priority::Batch)
        .await
        .expect("reserve")
        .send(Item::new(id), ticket)
        .expect("send");
      (id, stub)
    }
  };

  // Stream A: item 0 reaches advance gate; 1 and 2 are prepared; 3 reaches prepare gate A.
  stubs.push(send(Address::new(1_u64), 0).await);
  settle().await;
  stubs.push(send(Address::new(1_u64), 1).await);
  stubs.push(send(Address::new(1_u64), 2).await);
  settle().await;
  stubs.push(send(Address::new(1_u64).ending(), 3).await);
  settle().await;

  // Stream B: item 10 reaches prepare gate B while item 11 stays queued (stream B asks).
  stubs.push(send(Address::new(2_u64), 10).await);
  stubs.push(send(Address::new(2_u64).ending(), 11).await);
  settle().await;

  // Gate 1 (all three gates closed): stream B asks (1), stream A holds 1 and 2 prepared (2).
  let snap1 = team.snapshot();

  // Gate 2: open prepare gate A -> stream A holds 1, 2, 3 prepared; member prepares stream B's 11.
  prep_guard_a.open();
  settle().await;
  let snap2 = team.snapshot();

  // Gate 3: open prepare gate B -> stream B finishes 10 and 11; stream A still holds 1, 2, 3.
  prep_guard_b.open();
  settle().await;
  let snap3 = team.snapshot();

  // End: open advance gate -> stream A finishes 0..=3; advance one sample period so member turns
  // are refreshed in the snapshot.
  adv_guard.open();
  advance_secs(1).await;
  let snap4 = team.snapshot();

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  assert_eq!(snap1.preparable(), 1, "stream B asks at gate 1");
  assert_eq!(snap1.prepared(), 2, "stream A has 2 prepared at gate 1");
  assert_eq!(snap2.preparable(), 0, "no stream asks at gate 2");
  assert_eq!(
    snap2.prepared(),
    4,
    "3 on stream A + 1 on stream B at gate 2"
  );
  assert_eq!(snap3.preparable(), 0, "no stream asks at gate 3");
  assert_eq!(snap3.prepared(), 3, "3 on stream A at gate 3");
  assert_eq!(snap4.preparable(), 0, "no stream asks at end");
  assert_eq!(snap4.prepared(), 0, "nothing prepared at end");
  let total_turns: u64 = snap4.members().iter().map(|m| m.turns()).sum();
  assert_eq!(total_turns, 12, "6 items x 2 stages = 12 turns");

  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)), "item {id}");
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn pipelined_a_launch_that_cannot_have_its_queues_is_refused() {
  // 64 MiB item at depth 2^22: `resolve` probes `()` (32 MiB ring, valid), while the real item's
  // ring requires 256 TiB and is refused before any member starts.
  type Huge = [u64; 1 << 23];

  struct HugeBuild(Arc<AtomicUsize>);
  struct HugePipelined;

  impl Build for HugeBuild {
    type State = HugePipelined;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      self.0.fetch_add(1, Ordering::SeqCst);
      Ok(HugePipelined)
    }
  }

  impl Pipelined for HugePipelined {
    type Item = Huge;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    fn prepare(&mut self, _: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      Ok(0)
    }

    fn advance(
      &mut self,
      _: &mut (),
      _: Result<Self::Prepared, Self::Fault>,
      _: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let built = Arc::new(AtomicUsize::new(0));
  let opts = resolve_pipelined_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    1 << 22,
    Some(1),
    None,
  );
  let launched = pipelined::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(HugeBuild(Arc::clone(&built)), below.edge(), EventLog::new()),
  )
  .await;

  match launched {
    Err(unstaffed) => {
      assert!(
        matches!(unstaffed.cause(), LaunchFailure::Queue),
        "expected LaunchFailure::Queue, got {:?}",
        unstaffed.cause()
      );
      assert_eq!(built.load(Ordering::SeqCst), 0);
    }
    Ok(staffed) => {
      let (team, producer) = staffed.into_parts();
      drop(producer);
      let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;
      panic!("expected LaunchFailure::Queue for unbuildable queue depth, but launch succeeded");
    }
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn pipelined_an_advance_asks_and_emits() {
  #[derive(Clone, Copy)]
  struct AddSvc;

  impl Service for AddSvc {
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
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(SvcWork)
    }
  }

  impl Work for SvcWork {
    type Item = u64;
    type Output = core::convert::Infallible;
    type Answer = Result<u64, &'static str>;
    type Fault = &'static str;
    type Stream = ();

    fn work(&mut self, _: &mut (), turn: &mut Turn<'_, Self>) -> Result<(), Fault<Self::Fault>> {
      for (at, &req) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, Ok(req + 1000));
      }
      Ok(())
    }
  }

  struct CallerBuild;
  struct CallerWork;

  impl Build for CallerBuild {
    type State = CallerWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CallerWork)
    }
  }

  impl Calls<AddSvc> for CallerWork {}

  impl Pipelined for CallerWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      Ok(item.id * 10)
    }

    fn advance(
      &mut self,
      _: &mut (),
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let val = prepared.unwrap_or(0);
      let reply = turn.request(AddSvc, Priority::Batch, val).unwrap_or(0);
      let _ = turn.emit((turn.item().id, reply));
      let _ = turn.answer(reply);
      Ok(())
    }
  }

  let svc_obs = EventLog::new();
  let svc_opts = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (svc_team, svc_prod) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_opts,
      Parts::new(SvcBuild, (), svc_obs.clone()),
    )
    .await
    .expect("service launch succeeds")
    .into_parts();

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let caller_opts = resolve_pipelined_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited),
    4,
    Some(2),
    None,
  );
  let (caller_team, caller_prod) =
    pipelined::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      caller_opts,
      Partitioner::new(),
      Parts::new(CallerBuild, below.edge(), EventLog::new())
        .with_service(AddSvc, Requests::over(svc_prod)),
    )
    .await
    .expect("pipelined caller launch succeeds")
    .into_parts();

  let (ticket, stub) = Ticket::new(7, &log);
  caller_prod
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve")
    .send(Item::new(7), ticket)
    .expect("send");

  wait_until_async(|| stub.outcome().is_some(), "pipelined advance answered").await;

  drop(caller_prod);
  let report = shutdown_after(caller_team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  advance_secs(2).await;
  wait_until_async(|| svc_obs.has_stopped(), "service stops on end of input").await;
  let svc_report = svc_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(svc_report.detached(), 0);

  assert_eq!(stub.outcome(), Some(Ok(1070)));
  let sent_values: Vec<(u64, u64)> = below.sent().into_iter().map(|(_, out)| out).collect();
  assert_eq!(sent_values, vec![(7, 1070)]);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_pipelined_one_stream_is_prepared_by_two_tasks() {
  /// Recorded `(item_id, prepared_result, is_last)` entries seen by `advance`.
  type AdvancedLog = Arc<Mutex<Vec<(u64, Result<u64, &'static str>, bool)>>>;

  struct TwoTaskBuild {
    gate0: AsyncGate,
    gate1: AsyncGate,
    gated: Arc<Mutex<Vec<(u64, MemberIndex)>>>,
    advanced: AdvancedLog,
  }

  struct TwoTaskWork {
    member: MemberIndex,
    gate0: AsyncGate,
    gate1: AsyncGate,
    gated: Arc<Mutex<Vec<(u64, MemberIndex)>>>,
    advanced: AdvancedLog,
  }

  impl AsyncBuild for TwoTaskBuild {
    type State = TwoTaskWork;
    type Error = core::convert::Infallible;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(TwoTaskWork {
        member: who.index(),
        gate0: self.gate0.clone(),
        gate1: self.gate1.clone(),
        gated: Arc::clone(&self.gated),
        advanced: Arc::clone(&self.advanced),
      })
    }
  }

  impl AsyncPipelined for TwoTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = Vec<u64>;
    type Prepared = u64;

    async fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      if item.id == 0 {
        lock(&self.gated).push((0, self.member));
        self.gate0.wait().await;
      } else if item.id == 1 {
        lock(&self.gated).push((1, self.member));
        self.gate1.wait().await;
      }
      Ok(item.id * 10)
    }

    async fn advance(
      &mut self,
      stream: &mut Self::Stream,
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.item().id;
      let last = turn.is_last();
      stream.push(id);
      lock(&self.advanced).push((id, prepared, last));
      let val = prepared.unwrap_or(u64::MAX);
      let _ = turn.emit((id, val)).await;
      let _ = turn.answer(id);
      Ok(())
    }
  }

  let gate0 = AsyncGate::new();
  let mut guard0 = OpenAsyncOnDrop::new(gate0.clone());
  let gate1 = AsyncGate::new();
  let mut guard1 = OpenAsyncOnDrop::new(gate1.clone());
  let gated = Arc::new(Mutex::new(Vec::new()));
  let advanced = Arc::new(Mutex::new(Vec::new()));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(64, &log);
  let observer = EventLog::new();

  let opts = resolve_pipelined_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited),
    64,
    Some(4),
    None,
  );
  let (team, producer) = pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      TwoTaskBuild {
        gate0,
        gate1,
        gated: Arc::clone(&gated),
        advanced: Arc::clone(&advanced),
      },
      below.edge(),
      observer,
    ),
  )
  .await
  .expect("pipelined tasks launch succeeds")
  .into_parts();

  let mut stubs = Vec::with_capacity(40);
  for id in 0..40_u64 {
    let mut addr = Address::new(10_u64);
    if id == 39 {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
  }

  settle().await;
  let at_gates = lock(&gated).clone();
  guard0.open();
  guard1.open();
  settle().await;

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  assert_eq!(
    at_gates.len(),
    2,
    "items 0 and 1 must both enter prepare before either gate opens: {at_gates:?}"
  );
  assert_ne!(
    at_gates[0].1, at_gates[1].1,
    "items 0 and 1 must prepare on two distinct task members"
  );

  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)), "item {id}");
  }
  let adv = lock(&advanced).clone();
  assert_eq!(adv.len(), 40);
  for (idx, &(id, prepared, last)) in adv.iter().enumerate() {
    let expected = u64::try_from(idx).unwrap();
    assert_eq!(id, expected);
    assert_eq!(prepared, Ok(expected * 10));
    assert_eq!(last, idx == 39);
  }
  let sent_values: Vec<(u64, u64)> = below.sent().into_iter().map(|(_, out)| out).collect();
  let expected_sent: Vec<(u64, u64)> = (0..40_u64).map(|id| (id, id * 10)).collect();
  assert_eq!(sent_values, expected_sent);

  let entries = log.entries();
  let ended: Vec<(usize, Fate)> = entries
    .iter()
    .enumerate()
    .filter_map(|(i, e)| match e {
      Entry::Ended(fate, _) => Some((i, *fate)),
      _ => None,
    })
    .collect();
  assert_eq!(ended.len(), 1, "one ended mark: {ended:?}");
  assert_eq!(ended[0].1, Fate::Whole);
  let last_out = entries
    .iter()
    .enumerate()
    .filter_map(|(i, e)| matches!(e, Entry::Sent(_)).then_some(i))
    .max()
    .expect("outputs logged");
  assert!(ended[0].0 > last_out, "ended follows every output");
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_pipelined_a_snapshot_reads_its_windows() {
  struct SnapTaskBuild {
    adv_gate: AsyncGate,
    prep_gate_a: AsyncGate,
    prep_gate_b: AsyncGate,
  }

  struct SnapTaskWork {
    adv_gate: AsyncGate,
    prep_gate_a: AsyncGate,
    prep_gate_b: AsyncGate,
  }

  impl AsyncBuild for SnapTaskBuild {
    type State = SnapTaskWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(SnapTaskWork {
        adv_gate: self.adv_gate.clone(),
        prep_gate_a: self.prep_gate_a.clone(),
        prep_gate_b: self.prep_gate_b.clone(),
      })
    }
  }

  impl AsyncPipelined for SnapTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    async fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      if item.id == 3 {
        self.prep_gate_a.wait().await;
      } else if item.id == 10 {
        self.prep_gate_b.wait().await;
      }
      Ok(item.id)
    }

    async fn advance(
      &mut self,
      _stream: &mut (),
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.item().id;
      if id == 0 {
        self.adv_gate.wait().await;
      }
      let _ = turn.answer(prepared.unwrap_or(id));
      Ok(())
    }
  }

  let adv_gate = AsyncGate::new();
  let mut adv_guard = OpenAsyncOnDrop::new(adv_gate.clone());
  let prep_gate_a = AsyncGate::new();
  let mut prep_guard_a = OpenAsyncOnDrop::new(prep_gate_a.clone());
  let prep_gate_b = AsyncGate::new();
  let mut prep_guard_b = OpenAsyncOnDrop::new(prep_gate_b.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);

  let opts = resolve_pipelined_opts(
    team_opts(3, Limit::Unlimited, Limit::Unlimited),
    8,
    Some(4),
    None,
  );
  let (team, producer) = pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      SnapTaskBuild {
        adv_gate,
        prep_gate_a,
        prep_gate_b,
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("pipelined tasks launch succeeds")
  .into_parts();

  let mut stubs = Vec::new();
  let send = |addr: Address<u64, u64>, id: u64| {
    let prod = producer.clone();
    let (ticket, stub) = Ticket::new(id, &log);
    async move {
      prod
        .reserve(&addr, Priority::Batch)
        .await
        .expect("reserve")
        .send(Item::new(id), ticket)
        .expect("send");
      (id, stub)
    }
  };

  stubs.push(send(Address::new(1_u64), 0).await);
  settle().await;
  stubs.push(send(Address::new(1_u64), 1).await);
  stubs.push(send(Address::new(1_u64), 2).await);
  settle().await;
  stubs.push(send(Address::new(1_u64).ending(), 3).await);
  settle().await;

  stubs.push(send(Address::new(2_u64), 10).await);
  stubs.push(send(Address::new(2_u64).ending(), 11).await);
  settle().await;

  let snap1 = team.snapshot();

  prep_guard_a.open();
  settle().await;
  let snap2 = team.snapshot();

  prep_guard_b.open();
  settle().await;
  let snap3 = team.snapshot();

  adv_guard.open();
  advance_secs(1).await;
  let snap4 = team.snapshot();

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  assert_eq!(snap1.preparable(), 1, "stream B asks at gate 1");
  assert_eq!(snap1.prepared(), 2, "stream A has 2 prepared at gate 1");
  assert_eq!(snap2.preparable(), 0, "no stream asks at gate 2");
  assert_eq!(
    snap2.prepared(),
    4,
    "3 on stream A + 1 on stream B at gate 2"
  );
  assert_eq!(snap3.preparable(), 0, "no stream asks at gate 3");
  assert_eq!(snap3.prepared(), 3, "3 on stream A at gate 3");
  assert_eq!(snap4.preparable(), 0, "no stream asks at end");
  assert_eq!(snap4.prepared(), 0, "nothing prepared at end");
  let total_turns: u64 = snap4.members().iter().map(|m| m.turns()).sum();
  assert_eq!(total_turns, 12, "6 items x 2 stages = 12 turns");

  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id)), "item {id}");
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_pipelined_an_advance_asks_and_emits() {
  #[derive(Clone, Copy)]
  struct AddSvc;

  impl Service for AddSvc {
    type Request = u64;
    type Response = u64;
    type Error = &'static str;
    type Fault = &'static str;
    type Lane = Priority;
  }

  struct SvcBuild;
  struct SvcWork;

  impl AsyncBuild for SvcBuild {
    type State = SvcWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(SvcWork)
    }
  }

  impl AsyncWork for SvcWork {
    type Item = u64;
    type Output = core::convert::Infallible;
    type Answer = Result<u64, &'static str>;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, &req) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, Ok(req + 1000));
      }
      Ok(())
    }
  }

  struct CallerBuild;
  struct CallerWork;

  impl AsyncBuild for CallerBuild {
    type State = CallerWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CallerWork)
    }
  }

  impl Calls<AddSvc> for CallerWork {}

  impl AsyncPipelined for CallerWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    async fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      Ok(item.id * 10)
    }

    async fn advance(
      &mut self,
      _: &mut (),
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let val = prepared.unwrap_or(0);
      let reply = turn
        .request(AddSvc, Priority::Batch, val)
        .await
        .unwrap_or(0);
      let _ = turn.emit((turn.item().id, reply)).await;
      let _ = turn.answer(reply);
      Ok(())
    }
  }

  let svc_obs = EventLog::new();
  let svc_opts = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 4);
  let (svc_team, svc_prod) =
    pooled::tasks::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      TokioRuntime,
      svc_opts,
      Parts::new(SvcBuild, (), svc_obs.clone()),
    )
    .await
    .expect("service launch succeeds")
    .into_parts();

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let caller_opts = resolve_pipelined_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited),
    4,
    Some(2),
    None,
  );
  let (caller_team, caller_prod) =
    pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      caller_opts,
      Partitioner::new(),
      Parts::new(CallerBuild, below.edge(), EventLog::new())
        .with_service(AddSvc, Requests::over(svc_prod)),
    )
    .await
    .expect("pipelined caller launch succeeds")
    .into_parts();

  let (ticket, stub) = Ticket::new(7, &log);
  caller_prod
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve")
    .send(Item::new(7), ticket)
    .expect("send");

  settle().await;

  drop(caller_prod);
  let report = shutdown_after(caller_team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  advance_secs(2).await;
  let svc_report = svc_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(svc_report.detached(), 0);

  assert_eq!(stub.outcome(), Some(Ok(1070)));
  let sent_values: Vec<(u64, u64)> = below.sent().into_iter().map(|(_, out)| out).collect();
  assert_eq!(sent_values, vec![(7, 1070)]);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_pipelined_a_window_of_answers_waits_on_one_stream() {
  /// Recorded `(item_id, prepared_result, is_last)` entries seen by `advance`.
  type AdvancedLog = Arc<Mutex<Vec<(u64, Result<u64, &'static str>, bool)>>>;

  struct RemoteBuild {
    gates: Arc<Vec<AsyncGate>>,
    replies: Arc<Vec<Mutex<Option<u64>>>>,
    waiting: Arc<Mutex<Vec<(u64, MemberIndex)>>>,
    advanced: AdvancedLog,
  }

  struct RemoteWork {
    member: MemberIndex,
    gates: Arc<Vec<AsyncGate>>,
    replies: Arc<Vec<Mutex<Option<u64>>>>,
    waiting: Arc<Mutex<Vec<(u64, MemberIndex)>>>,
    advanced: AdvancedLog,
  }

  impl AsyncBuild for RemoteBuild {
    type State = RemoteWork;
    type Error = core::convert::Infallible;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(RemoteWork {
        member: who.index(),
        gates: Arc::clone(&self.gates),
        replies: Arc::clone(&self.replies),
        waiting: Arc::clone(&self.waiting),
        advanced: Arc::clone(&self.advanced),
      })
    }
  }

  impl AsyncPipelined for RemoteWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    async fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      let at = usize::try_from(item.id).unwrap();
      lock(&self.waiting).push((item.id, self.member));
      self.gates[at].wait().await;
      Ok(lock(&self.replies[at]).unwrap_or(u64::MAX))
    }

    async fn advance(
      &mut self,
      _: &mut (),
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.item().id;
      let last = turn.is_last();
      lock(&self.advanced).push((id, prepared, last));
      let _ = turn.answer(prepared.unwrap_or(u64::MAX));
      Ok(())
    }
  }

  let gates: Arc<Vec<AsyncGate>> = Arc::new((0..4).map(|_| AsyncGate::new()).collect());
  let mut guards: Vec<OpenAsyncOnDrop> = gates.iter().cloned().map(OpenAsyncOnDrop::new).collect();
  let replies: Arc<Vec<Mutex<Option<u64>>>> = Arc::new((0..4).map(|_| Mutex::new(None)).collect());
  let waiting = Arc::new(Mutex::new(Vec::new()));
  let advanced = Arc::new(Mutex::new(Vec::new()));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);

  let opts = resolve_pipelined_opts(
    team_opts(4, Limit::Unlimited, Limit::Unlimited),
    8,
    Some(4),
    None,
  );
  let (team, producer) = pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      RemoteBuild {
        gates: Arc::clone(&gates),
        replies: Arc::clone(&replies),
        waiting: Arc::clone(&waiting),
        advanced: Arc::clone(&advanced),
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("pipelined tasks launch succeeds")
  .into_parts();

  let mut stubs = Vec::new();
  for id in 0..4_u64 {
    let mut addr = Address::new(1_u64);
    if id == 3 {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
  }

  // All four prepares wait for the remote party at once.
  settle().await;
  let all_waiting = lock(&waiting).clone();

  // Answer them last to first.
  for idx in (0..4_usize).rev() {
    *lock(&replies[idx]) = Some((idx as u64) * 100);
    guards[idx].open();
    settle().await;
  }

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);

  assert_eq!(
    all_waiting.len(),
    4,
    "all four prepares must wait for the remote party at once: {all_waiting:?}"
  );
  let members: std::collections::BTreeSet<MemberIndex> =
    all_waiting.iter().map(|&(_, m)| m).collect();
  assert_eq!(members.len(), 4, "four distinct members prepared at once");

  assert_eq!(
    *lock(&advanced),
    vec![
      (0, Ok(0), false),
      (1, Ok(100), false),
      (2, Ok(200), false),
      (3, Ok(300), true),
    ]
  );
  for (id, stub) in stubs {
    assert_eq!(stub.outcome(), Some(Ok(id * 100)), "item {id}");
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_pipelined_a_prepare_that_never_answers_is_cancelled() {
  static NEXT_STATE: AtomicUsize = AtomicUsize::new(1);

  struct TrackedState {
    id: usize,
    count: u64,
  }

  impl Default for TrackedState {
    fn default() -> Self {
      Self {
        id: NEXT_STATE.fetch_add(1, Ordering::SeqCst),
        count: 0,
      }
    }
  }

  struct FixedPlacer;

  impl Placer<u64> for FixedPlacer {
    fn place(&self, key: &u64, members: &Members<'_>) -> Option<MemberIndex> {
      let idx = match *key {
        20 => 0,
        30 => 1,
        _ => return None,
      };
      members.iter().nth(idx)
    }
  }

  struct PendingDropCount {
    drops: Arc<AtomicUsize>,
  }

  impl Future for PendingDropCount {
    type Output = Result<u64, Fault<&'static str>>;

    fn poll(self: core::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
      Poll::Pending
    }
  }

  impl Drop for PendingDropCount {
    fn drop(&mut self) {
      self.drops.fetch_add(1, Ordering::SeqCst);
    }
  }

  enum PrepFut {
    Ready(Option<u64>),
    Forever(PendingDropCount),
  }

  impl Future for PrepFut {
    type Output = Result<u64, Fault<&'static str>>;

    fn poll(self: core::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
      match self.get_mut() {
        Self::Ready(val) => Poll::Ready(Ok(val.take().expect("ready polled once"))),
        Self::Forever(inner) => core::pin::Pin::new(inner).poll(cx),
      }
    }
  }

  /// Recorded `(item_id, stream_count, prepared, member)` entries seen by `advance`.
  type StreamSeenLog = Arc<Mutex<Vec<(u64, usize, u64, Member)>>>;

  struct CancelPrepBuild {
    gate_m1: AsyncGate,
    future_drops: Arc<AtomicUsize>,
    stream2_seen: StreamSeenLog,
  }

  struct CancelPrepWork {
    member: Member,
    gate_m1: AsyncGate,
    future_drops: Arc<AtomicUsize>,
    stream2_seen: StreamSeenLog,
  }

  impl AsyncBuild for CancelPrepBuild {
    type State = CancelPrepWork;
    type Error = core::convert::Infallible;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CancelPrepWork {
        member: who,
        gate_m1: self.gate_m1.clone(),
        future_drops: Arc::clone(&self.future_drops),
        stream2_seen: Arc::clone(&self.stream2_seen),
      })
    }
  }

  impl AsyncPipelined for CancelPrepWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = TrackedState;
    type Prepared = u64;

    fn prepare(
      &mut self,
      item: &Self::Item,
    ) -> impl Future<Output = Result<Self::Prepared, Fault<Self::Fault>>> + Send {
      if item.id == 5 {
        PrepFut::Forever(PendingDropCount {
          drops: Arc::clone(&self.future_drops),
        })
      } else {
        PrepFut::Ready(Some(item.id))
      }
    }

    async fn advance(
      &mut self,
      stream: &mut Self::Stream,
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.item().id;
      if id == 99 {
        self.gate_m1.wait().await;
      }
      stream.count += 1;
      if id == 100 || id == 101 {
        lock(&self.stream2_seen).push((id, stream.id, stream.count, self.member));
      }
      let _ = turn.answer(prepared.unwrap_or(id));
      Ok(())
    }
  }

  let gate_m1 = AsyncGate::new();
  let mut guard_m1 = OpenAsyncOnDrop::new(gate_m1.clone());
  let future_drops = Arc::new(AtomicUsize::new(0));
  let stream2_seen = Arc::new(Mutex::new(Vec::new()));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let observer = EventLog::new();

  let team_options = team_opts(2, Limit::After(Duration::from_secs(1)), Limit::Unlimited)
    .with_backoff(Duration::ZERO)
    .with_restart_limit(5);
  let opts = resolve_pipelined_opts(team_options, 8, Some(4), None);
  let (team, producer) = pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, FixedPlacer>(
    TokioRuntime,
    opts,
    Partitioner::new().with_placer(FixedPlacer),
    Parts::new(
      CancelPrepBuild {
        gate_m1,
        future_drops: Arc::clone(&future_drops),
        stream2_seen: Arc::clone(&stream2_seen),
      },
      below.edge(),
      observer,
    ),
  )
  .await
  .expect("pipelined tasks launch succeeds")
  .into_parts();

  let send = |addr: Address<u64, u64>, id: u64| {
    let prod = producer.clone();
    let (ticket, stub) = Ticket::new(id, &log);
    async move {
      prod
        .reserve(&addr, Priority::Batch)
        .await
        .expect("reserve")
        .send(Item::new(id), ticket)
        .expect("send");
      stub
    }
  };

  // Stream 2 (key 20) opens on member 0 with item 100.
  let stub100 = send(Address::new(20_u64), 100).await;
  settle().await;

  // Hold member 1 in advance(99) on key 30 so only member 0 is free to take prepare(5).
  let stub99 = send(Address::new(30_u64).ending(), 99).await;
  settle().await;

  // Stream 1 (key 10): member 0 takes prepare(5) and waits forever.
  let stub5 = send(Address::new(10_u64), 5).await;
  settle().await;

  // Free member 1 so it prepares items 6 and 7 of stream 1, resting them in stream 1's window.
  guard_m1.open();
  settle().await;
  let stub6 = send(Address::new(10_u64), 6).await;
  let stub7 = send(Address::new(10_u64).ending(), 7).await;
  settle().await;

  // Advance past the 1 s stall timeout: member 0 is fenced, reclaimed, cancelled, and rebuilt.
  advance_secs(4).await;
  let snap_after_cancel = team.snapshot();

  // Send item 101 to finish stream 2: it must advance from where stream 2 stood, on its own state.
  let stub101 = send(Address::new(20_u64).ending(), 101).await;
  settle().await;

  let window_lifted = stub6.outcome().is_some() && stub7.outcome().is_some();
  drop(producer);
  let how = if window_lifted {
    Shutdown::Graceful(Deadline::unlimited())
  } else {
    Shutdown::Abort(Grace::after(Duration::ZERO))
  };
  let report = shutdown_after(team, how, 2).await;
  assert_eq!(report.detached(), 0);

  assert_eq!(stub100.outcome(), Some(Ok(100)));
  assert_eq!(stub99.outcome(), Some(Ok(99)));
  assert!(
    matches!(
      stub5.outcome(),
      Some(Err(Unanswered::Blamed(ref loss))) if loss.kind() == LossKind::Stalled
    ),
    "item 5 must read Blamed(Stalled), got {:?}",
    stub5.outcome()
  );
  assert!(
    matches!(
      stub6.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    ),
    "item 6 must read Displaced(Lost), got {:?}",
    stub6.outcome()
  );
  assert!(
    matches!(
      stub7.outcome(),
      Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
    ),
    "item 7 must read Displaced(Lost), got {:?}",
    stub7.outcome()
  );
  assert_eq!(
    future_drops.load(Ordering::SeqCst),
    1,
    "stalled prepare future must be dropped once"
  );
  assert_eq!(
    snap_after_cancel.members()[0].generation(),
    Generation::new(1),
    "stalled member must be one generation on"
  );
  assert_eq!(stub101.outcome(), Some(Ok(101)));
  let s2 = lock(&stream2_seen).clone();
  assert_eq!(s2.len(), 2, "stream 2 advanced items 100 and 101: {s2:?}");
  assert_eq!(s2[0].0, 100);
  assert_eq!(s2[1].0, 101);
  assert_eq!(s2[0].1, s2[1].1, "stream 2 kept its own state");
  assert_eq!(s2[0].2, 1);
  assert_eq!(s2[1].2, 2);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_pipelined_a_stop_reaches_an_advance_that_waits() {
  struct Own {
    woken: AtomicBool,
    task: Mutex<Option<Waker>>,
  }

  impl std::task::Wake for Own {
    fn wake(self: Arc<Self>) {
      self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
      self.woken.store(true, Ordering::SeqCst);
      if let Some(waker) = lock(&self.task).clone() {
        waker.wake();
      }
    }
  }

  struct WaitingBuild(Arc<AtomicBool>);
  struct WaitingWork(Arc<AtomicBool>);

  impl AsyncBuild for WaitingBuild {
    type State = WaitingWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(WaitingWork(Arc::clone(&self.0)))
    }
  }

  impl AsyncPipelined for WaitingWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    async fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      Ok(item.id)
    }

    async fn advance(
      &mut self,
      _: &mut (),
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let waiting = Arc::clone(&self.0);
      let own = Arc::new(Own {
        woken: AtomicBool::new(true),
        task: Mutex::new(None),
      });
      let mut stopping = pin!(turn.stopping());
      let mut never = pin!(core::future::pending::<()>());
      poll_fn(|cx| {
        *lock(&own.task) = Some(cx.waker().clone());
        let _ = never.as_mut().poll(cx);
        if !own.woken.swap(false, Ordering::SeqCst) {
          return Poll::Pending;
        }
        let polled = stopping
          .as_mut()
          .poll(&mut Context::from_waker(&Waker::from(Arc::clone(&own))));
        if polled.is_pending() {
          waiting.store(true, Ordering::SeqCst);
        }
        polled
      })
      .await;
      let _ = turn.answer(prepared.unwrap_or(turn.item().id));
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let waiting = Arc::new(AtomicBool::new(false));
  let opts = resolve_pipelined_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    4,
    Some(2),
    None,
  );
  let (team, producer) = pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      WaitingBuild(Arc::clone(&waiting)),
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("pipelined tasks launch succeeds")
  .into_parts();

  let (ticket, stub) = Ticket::new(42, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve")
    .send(Item::new(42), ticket)
    .expect("send");
  settle().await;
  assert!(
    waiting.load(Ordering::SeqCst),
    "advance must park in its wait for the stop before the abort begins"
  );

  let mut stop = pin!(team.shutdown(Shutdown::Abort(Grace::after(Duration::from_secs(10)))));
  let answered = match poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await {
    Poll::Ready(report) => Some(report),
    Poll::Pending => {
      advance_secs(1).await;
      match poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await {
        Poll::Ready(report) => Some(report),
        Poll::Pending => None,
      }
    }
  };
  let Some(report) = answered else {
    advance_secs(10).await;
    let _ = stop.await;
    panic!("the stop has not answered after one second");
  };
  assert_eq!(report.detached(), 0);
  assert_eq!(stub.outcome(), Some(Ok(42)));
}

/// A team of tasks tells its events on the one thread of this runtime: a subscriber that is set for
/// that thread hears each of them, in the order of the observer.
#[cfg(feature = "tracing")]
#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_task_team_tells_its_subscriber_what_it_tells_its_observer() {
  use crate::fixtures::listener::{Heard, Listener};

  struct PanicWork;
  impl AsyncWork for PanicWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      panic!("a body panics");
    }
  }
  struct PanicBuild;
  impl AsyncBuild for PanicBuild {
    type State = PanicWork;
    type Error = &'static str;

    fn build(
      &self,
      _who: Member,
    ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
      ready(Ok(PanicWork))
    }
  }

  let heard = Arc::new(Heard::default());
  let _current = tracing::subscriber::set_default(Listener::new(&heard));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(PanicBuild, below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  let _stub = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let _ = shutdown_after(team, Shutdown::Abort(Grace::after(Duration::ZERO)), 2).await;

  let lines = heard.take();
  assert!(lines[0].starts_with(&format!(
    "span ERROR resident team root=true label={LABEL:?}"
  )));
  let words: Vec<&str> = lines
    .iter()
    .filter_map(|line| line.split_once(" event=\"")?.1.split('"').next())
    .collect();
  let told: Vec<&str> = observer
    .events()
    .iter()
    .map(|event| match event {
      Event::Watched(_) => "watched",
      Event::Built(_) => "built",
      Event::Lost(_) => "lost",
      Event::Stopped(_) => "stopped",
      other => panic!("not of this law: {other:?}"),
    })
    .collect();
  assert_eq!(words, told);
  assert!(told.contains(&"lost"));
  assert_eq!(told.last(), Some(&"stopped"));
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_member_left_behind_in_a_flush_does_not_keep_the_last_flush_waiting() {
  let stepper = Stepper::install(91);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let gate = stepper.gate();
  let mut guard = OpenOnDrop::new(gate.clone());

  // The later item's output waits for the earlier one's answer: the flush behind that answer's
  // mark sends it, and polls with the waker of the team's flusher.
  let build = FnBuild::new(|_| {
    Ok(FnWork::<(u64, u64)>::new(|turn| {
      let ids = [turn.items()[0].id, turn.items()[1].id];
      turn
        .emit(1, (ids[1], 0))
        .expect("a member does not wait for its own items");
      let _ = turn.answer(1, ids[1]);
      let _ = turn.answer(0, ids[0]);
      Ok(())
    }))
  });
  let team = team_opts(1, Limit::After(Duration::from_secs(3)), Limit::Unlimited);
  let parts = Parts::new(
    build,
    crate::reorder::Reorder::new(nz(4), below.edge()),
    observer.clone(),
  )
  .with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolve_opts(team, 2, 2, 8), parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let hangs = gate.clone();
  below.on_send(move || hangs.wait());
  stepper.hold(member(0, 0));
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  stepper.let_run(member(0, 0));
  settle().await;
  assert_eq!((s1.outcome(), s2.outcome()), (Some(Ok(1)), Some(Ok(2))));
  assert!(below.sent().is_empty(), "the member stands inside the send");

  // The input ends: a graceful stop with no deadline. The member is left behind, and the team's
  // last flush finds the inner out.
  drop(producer);
  advance_secs(6).await;
  assert_eq!(observer.out_of_service().len(), 1);
  assert!(
    !observer.has_stopped(),
    "the last flush waits for the inner"
  );

  // The member comes back with the inner, and finishes the lane.
  guard.open();
  advance_secs(3).await;
  assert_eq!(below.sent().len(), 1);
  assert_eq!(below.marks().len(), 4, "two begun, and two settled");
  assert!(observer.has_stopped(), "nobody told the team's last flush");
  drop(team);
}

#[test]
fn dropping_unpolled_keyed_launch_catches_panicking_placer_drop() {
  struct PanickyDropPlacer;

  impl Placer<u64> for PanickyDropPlacer {
    fn place(&self, _key: &u64, _members: &Members<'_>) -> Option<MemberIndex> {
      None
    }
  }

  impl Drop for PanickyDropPlacer {
    fn drop(&mut self) {
      panic!("unpolled launch placer drop panicked");
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let opts = resolve_keyed_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 4, None);
  let launch = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, PanickyDropPlacer>(
    TokioRuntime,
    opts,
    Partitioner::new().with_placer(PanickyDropPlacer),
    Parts::new(answer_build(), below.edge(), EventLog::new()),
  );
  let dropped = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(launch)));
  assert!(
    dropped.is_ok(),
    "dropping an unpolled keyed::threads launch future must catch a panicking placer destructor"
  );
}

#[test]
fn dropping_unpolled_pipelined_threads_launch_catches_panicking_placer_drop() {
  struct PanickyDropPlacer;

  impl Placer<u64> for PanickyDropPlacer {
    fn place(&self, _key: &u64, _members: &Members<'_>) -> Option<MemberIndex> {
      None
    }
  }

  impl Drop for PanickyDropPlacer {
    fn drop(&mut self) {
      panic!("unpolled pipelined threads launch placer drop panicked");
    }
  }

  struct DummyBuild;
  struct DummyWork;

  impl Build for DummyBuild {
    type State = DummyWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(DummyWork)
    }
  }

  impl Pipelined for DummyWork {
    type Item = Item;
    type Prepared = u64;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      Ok(item.id)
    }

    fn advance(
      &mut self,
      _: &mut Self::Stream,
      _: Result<Self::Prepared, Self::Fault>,
      _: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let opts = resolve_pipelined_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    4,
    Some(2),
    None,
  );
  let launch = pipelined::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, PanickyDropPlacer>(
    TokioRuntime,
    opts,
    Partitioner::new().with_placer(PanickyDropPlacer),
    Parts::new(DummyBuild, below.edge(), EventLog::new()),
  );
  let dropped = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(launch)));
  assert!(
    dropped.is_ok(),
    "dropping an unpolled pipelined::threads launch future must catch a panicking placer destructor"
  );
}

#[test]
fn dropping_unpolled_pipelined_tasks_launch_catches_panicking_placer_drop() {
  struct PanickyDropPlacer;

  impl Placer<u64> for PanickyDropPlacer {
    fn place(&self, _key: &u64, _members: &Members<'_>) -> Option<MemberIndex> {
      None
    }
  }

  impl Drop for PanickyDropPlacer {
    fn drop(&mut self) {
      panic!("unpolled pipelined tasks launch placer drop panicked");
    }
  }

  struct DummyBuild;
  struct DummyWork;

  impl AsyncBuild for DummyBuild {
    type State = DummyWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(DummyWork)
    }
  }

  impl AsyncPipelined for DummyWork {
    type Item = Item;
    type Prepared = u64;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      Ok(item.id)
    }

    async fn advance(
      &mut self,
      _: &mut Self::Stream,
      _: Result<Self::Prepared, Self::Fault>,
      _: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let opts = resolve_pipelined_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    4,
    Some(2),
    None,
  );
  let launch = pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, PanickyDropPlacer>(
    TokioRuntime,
    opts,
    Partitioner::new().with_placer(PanickyDropPlacer),
    Parts::new(DummyBuild, below.edge(), EventLog::new()),
  );
  let dropped = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(launch)));
  assert!(
    dropped.is_ok(),
    "dropping an unpolled pipelined::tasks launch future must catch a panicking placer destructor"
  );
}

/// A body whose calls never return.
struct NeverEnds;

impl AsyncBuild for NeverEnds {
  type State = Self;
  type Error = &'static str;

  fn build(
    &self,
    _member: Member,
  ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
    ready(Ok(Self))
  }
}

impl AsyncWork for NeverEnds {
  type Item = Item;
  type Output = (u64, u64);
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    _turn: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
    core::future::pending()
  }
}

/// How every timer of a runtime fails, from one moment on.
#[derive(Debug, Clone, Copy)]
enum TimerFault {
  /// None is reset, and none is made.
  Unset,
  /// One that is polled panics. The next 64 polls do, and none after them: so a driver that polls
  /// one timer after another without an end goes on, and its law reads that it did.
  Unpolled,
}

impl TimerFault {
  fn begin(self) {
    match self {
      Self::Unset => timers::fail(u32::MAX, u32::MAX),
      Self::Unpolled => timers::fail_polls(64),
    }
  }

  fn end() {
    timers::fail(0, 0);
    timers::fail_polls(0);
  }
}

/// What a team does whose runtime's timers fail it as `fault` says: as an aborting stop that gives
/// `grace` begins, or, with none, in service.
async fn runs_out_of_timers(fault: TimerFault, grace: Option<Duration>) {
  let case = format!("{fault:?}, {grace:?}");
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let (team, producer) = pooled::tasks::<_, _, Ticket, _, _, _>(
    FaultyTimers,
    resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8),
    Parts::new(NeverEnds, below.edge(), observer.clone()),
  )
  .await
  .expect("the team is launched")
  .into_parts();
  let in_hand = send_item(&producer, Priority::Batch, 1, &log).await;
  advance_secs(2).await;
  assert!(observer.callback_panics().is_empty());
  let queued = send_item(&producer, Priority::Batch, 2, &log).await;

  let asked = timers::asked();
  if let Some(grace) = grace {
    // The stop settles what is queued before it arms its grace.
    queued.in_settle(move || fault.begin());
    let stop = shutdown_after(team, Shutdown::Abort(Grace::after(grace)), 2);
    // This timer is tokio's own, and does not fail.
    let report = tokio::time::timeout(Duration::from_secs(30), stop)
      .await
      .unwrap_or_else(|_| panic!("{case}: the stop waits for a grace that nothing ends"));
    assert_eq!(report.detached(), 0);
  } else {
    fault.begin();
    advance_secs(2).await;
    assert!(
      observer.has_stopped(),
      "{case}: the team waits for no timer"
    );
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  }
  TimerFault::end();
  assert!(observer.has_stopped(), "{case}");
  // The timer that failed, and the one that is made in its place: neither is tried over and over.
  let told = [CallbackKind::Waker, CallbackKind::Waker];
  assert_eq!(observer.callback_panics(), told, "{case}");
  assert_eq!(timers::asked() - asked, 1, "{case}");
  for stub in [in_hand, queued] {
    assert_eq!(
      stub.outcome(),
      Some(Err(Unanswered::Stopped(Stopping::Aborting))),
      "{case}"
    );
  }
  assert!(matches!(
    producer.try_reserve(Priority::Batch).map(drop),
    Err(TryRefused::Refused(Refused::Stopped(Stopping::Aborting)))
  ));
}

/// The runtime's timers are caller code: a panic of one is told, and unwinds nobody. One whose
/// reset panicked is made again; and where that panics too, nobody is left to time a stall or a
/// grace, and the team stops in order, at once. No team is launched on a runtime that makes none.
#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_timer_that_panics_is_told_and_made_again() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let (team, producer) = pooled::tasks::<_, _, Ticket, _, _, _>(
    FaultyTimers,
    resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8),
    Parts::new(async_answer_build(), below.edge(), observer.clone()),
  )
  .await
  .expect("the team is launched")
  .into_parts();
  timers::fail(1, 0);
  advance_secs(4).await;
  assert_eq!(observer.callback_panics(), [CallbackKind::Waker]);
  let stub = send_item(&producer, Priority::Batch, 1, &log).await;
  advance_secs(2).await;
  assert_eq!(stub.outcome(), Some(Ok(1)));

  // The stop is read at a sample, whose moment a timer brings.
  let how = Shutdown::Graceful(Deadline::unlimited());
  let report = shutdown_after(team, how, 4).await;
  assert_eq!(report.detached(), 0);
  assert!(observer.has_stopped());
  assert_eq!(observer.callback_panics(), [CallbackKind::Waker]);

  runs_out_of_timers(TimerFault::Unset, None).await;
  runs_out_of_timers(TimerFault::Unset, Some(Duration::from_secs(600))).await;

  // Refused as where its supervisor is dropped, whether or not it must time its builds.
  for builds in [Limit::Unlimited, Limit::After(Duration::from_secs(60))] {
    timers::fail(0, u32::MAX);
    let launched = pooled::tasks::<_, _, Ticket, _, _, _>(
      FaultyTimers,
      resolve_opts(team_opts(1, Limit::Unlimited, builds), 1, 1, 8),
      Parts::new(NeverEnds, below.edge(), observer.clone()),
    )
    .await;
    timers::fail(0, 0);
    let refused = launched.expect_err("the launch is refused");
    assert!(matches!(refused.cause(), LaunchFailure::Member(_)));
  }
}

/// A timer whose poll panicked is not polled again: another is made. Where each panics as its time
/// comes, it has timed that much, and the team serves on. Where the one that is made in its place
/// panics at once too, the runtime times nothing, and the team stops as where it makes none.
#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_timer_whose_poll_panics_is_told_and_made_again() {
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let (team, producer) = pooled::tasks::<_, _, Ticket, _, _, _>(
    FaultyTimers,
    resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8),
    Parts::new(async_answer_build(), below.edge(), observer.clone()),
  )
  .await
  .expect("the team is launched")
  .into_parts();
  let asked = timers::asked();
  for periods in 1..=3 {
    timers::fail_polls(1);
    advance_secs(1).await;
    let told = vec![CallbackKind::Waker; periods];
    assert_eq!(observer.callback_panics(), told);
    assert_eq!((timers::asked() - asked) as usize, periods);
  }
  let stub = send_item(&producer, Priority::Batch, 1, &log).await;
  advance_secs(2).await;
  assert_eq!(stub.outcome(), Some(Ok(1)));
  let how = Shutdown::Graceful(Deadline::unlimited());
  let report = shutdown_after(team, how, 4).await;
  assert_eq!(report.detached(), 0);
  assert_eq!(observer.callback_panics(), [CallbackKind::Waker; 3]);

  runs_out_of_timers(TimerFault::Unpolled, None).await;
  runs_out_of_timers(TimerFault::Unpolled, Some(Duration::from_secs(600))).await;

  // No team is launched on such a runtime.
  let observer = EventLog::new();
  TimerFault::Unpolled.begin();
  let launched = pooled::tasks::<_, _, Ticket, _, _, _>(
    FaultyTimers,
    resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8),
    Parts::new(NeverEnds, below.edge(), observer.clone()),
  )
  .await;
  TimerFault::end();
  let refused = launched.expect_err("the launch is refused");
  assert!(matches!(refused.cause(), LaunchFailure::Member(_)));
  assert_eq!(observer.callback_panics(), [CallbackKind::Waker; 2]);
}

/// A grace whose end no clock can read is a grace all the same: a stop that nothing times any more
/// waits for it no longer than for one of ten minutes.
#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_grace_with_no_end_is_over_where_nothing_times_it() {
  runs_out_of_timers(TimerFault::Unset, Some(Duration::MAX)).await;
}

/// An item of a scope that was released is refused, on every key, for as long as the team remembers
/// that release: as many of them as its options say, the oldest forgotten first.
#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_team_remembers_the_released_scopes_that_its_options_say() {
  // Scope 1 is released before scope 2.
  for (most, refused) in [
    (crate::DEFAULT_RELEASED_SCOPES, [true, true]),
    (1, [false, true]),
    (0, [false, false]),
  ] {
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let team = team_opts(1, Limit::Unlimited, Limit::Unlimited);
    let depths = fairlane::PerLane::from_fn(|_| nz(8));
    let options = keyed::Options::new(team, depths).with_released_scopes(most);
    let resolved = options
      .resolve(&crate::Machine::with_cores(nz(1)))
      .expect("the options resolve");
    let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      resolved,
      Partitioner::new(),
      Parts::new(answer_build(), below.edge(), EventLog::new()),
    )
    .await
    .expect("the team is launched")
    .into_parts();
    for scope in [1, 2] {
      let opens = Address::new(10 * scope).under(scope);
      let permit = producer.reserve(&opens, Priority::Batch).await;
      let (ticket, _stub) = Ticket::new(scope, &log);
      assert!(
        permit
          .expect("nothing is released yet")
          .send(Item::new(scope), ticket)
          .is_ok()
      );
      assert_eq!(producer.release(|&released| released == scope), 1);
    }
    for (scope, refused) in [1, 2].into_iter().zip(refused) {
      // A key that no stream was opened for.
      let late = Address::new(10 * scope + 1).under(scope);
      let answer = producer.reserve(&late, Priority::Batch).await.map(drop);
      match answer {
        Err(Refused::Displaced(Displacement::Released)) if refused => {}
        Ok(()) if !refused => {}
        answer => panic!("scope {scope}, of {most} remembered: {answer:?}"),
      }
    }
    drop(producer);
    let how = Shutdown::Graceful(Deadline::unlimited());
    let report = shutdown_after(team, how, 4).await;
    assert_eq!(report.detached(), 0);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn pipelined_a_graceful_stop_finishes_each_open_stream_once() {
  struct FinishPipelinedBuild {
    finished: Arc<Mutex<Vec<Vec<u64>>>>,
  }

  struct FinishPipelinedWork {
    finished: Arc<Mutex<Vec<Vec<u64>>>>,
  }

  impl Build for FinishPipelinedBuild {
    type State = FinishPipelinedWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FinishPipelinedWork {
        finished: Arc::clone(&self.finished),
      })
    }
  }

  impl Pipelined for FinishPipelinedWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = Vec<u64>;
    type Prepared = u64;

    fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      Ok(item.id * 10)
    }

    fn advance(
      &mut self,
      stream: &mut Self::Stream,
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.item().id;
      stream.push(id);
      let val = prepared.expect("prepare succeeded");
      turn.answer(val).expect("answer succeeds");
      Ok(())
    }

    fn finish(&mut self, stream: &mut Self::Stream, tail: &mut Tail<'_, Self::Output>) {
      lock(&self.finished).push(stream.clone());
      let first = stream[0];
      tail.emit((first, 1)).expect("tail emit succeeds");
    }
  }

  let stepper = Stepper::install(101);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let finished = Arc::new(Mutex::new(Vec::new()));
  let opts = resolve_pipelined_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited),
    8,
    Some(2),
    None,
  );
  let (team, producer) = pipelined::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      FinishPipelinedBuild {
        finished: Arc::clone(&finished),
      },
      below.edge(),
      EventLog::new(),
    )
    .with_stepper(&stepper),
  )
  .await
  .expect("pipelined launch succeeds")
  .into_parts();

  // Two open streams that advanced an item, one that ended cleanly, and one given up.
  let mut stubs = Vec::new();
  for (key, id, ending) in [
    (1_u64, 10_u64, false),
    (2, 20, false),
    (3, 30, true),
    (4, 40, false),
  ] {
    let mut addr = Address::new(key);
    if ending {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
  }
  settle().await;
  for (id, stub) in &stubs {
    assert_eq!(stub.outcome(), Some(Ok(id * 10)), "item {id} answered");
  }
  assert!(producer.give_up(&Address::new(4_u64)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!((report.finished(), report.detached()), (2, 0));

  let mut hooks = lock(&finished).clone();
  hooks.sort_unstable();
  assert_eq!(hooks, [vec![10], vec![20]]);

  let mut sent: Vec<_> = below.sent().into_iter().map(|(_, out)| out).collect();
  sent.sort_unstable();
  assert_eq!(sent, [(10, 1), (20, 1)]);

  let entries = log.entries();
  let tails: Vec<_> = entries
    .iter()
    .filter(|entry| matches!(entry, Entry::Tail(_)))
    .collect();
  assert_eq!(tails.len(), 2, "two tails total: {entries:?}");
  let stopped = Fate::GivenUp(OutcomeKind::Stopped);
  for origin in [10_u64, 20] {
    let tail = entries
      .iter()
      .position(|entry| matches!(entry, Entry::Tail(f) if f.origin == origin));
    let ended = entries.iter().position(
      |entry| matches!(entry, Entry::Ended(fate, f) if *fate == stopped && f.origin == origin),
    );
    assert!(
      matches!((tail, ended), (Some(tail), Some(ended)) if tail < ended),
      "tail stands before its stream's ended for item {origin}: {entries:?}"
    );
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_pipelined_a_graceful_stop_finishes_each_open_stream_once() {
  struct FinishTaskPipelinedBuild {
    finished: Arc<Mutex<Vec<Vec<u64>>>>,
  }

  struct FinishTaskPipelinedWork {
    finished: Arc<Mutex<Vec<Vec<u64>>>>,
  }

  impl AsyncBuild for FinishTaskPipelinedBuild {
    type State = FinishTaskPipelinedWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FinishTaskPipelinedWork {
        finished: Arc::clone(&self.finished),
      })
    }
  }

  impl AsyncPipelined for FinishTaskPipelinedWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = Vec<u64>;
    type Prepared = u64;

    async fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      Ok(item.id * 10)
    }

    async fn advance(
      &mut self,
      stream: &mut Self::Stream,
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.item().id;
      stream.push(id);
      let val = prepared.expect("prepare succeeded");
      turn.answer(val).expect("answer succeeds");
      Ok(())
    }

    async fn finish(&mut self, stream: &mut Self::Stream, tail: &mut AsyncTail<'_, Self::Output>) {
      lock(&self.finished).push(stream.clone());
      let first = stream[0];
      tail.emit((first, 1)).await.expect("tail emit succeeds");
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(16, &log);
  let finished = Arc::new(Mutex::new(Vec::new()));
  let opts = resolve_pipelined_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited),
    8,
    Some(2),
    None,
  );
  let (team, producer) = pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(
      FinishTaskPipelinedBuild {
        finished: Arc::clone(&finished),
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("pipelined tasks launch succeeds")
  .into_parts();

  let mut stubs = Vec::new();
  for (key, id, ending) in [
    (1_u64, 10_u64, false),
    (2, 20, false),
    (3, 30, true),
    (4, 40, false),
  ] {
    let mut addr = Address::new(key);
    if ending {
      addr = addr.ending();
    }
    let (ticket, stub) = Ticket::new(id, &log);
    producer
      .reserve(&addr, Priority::Batch)
      .await
      .expect("reserve")
      .send(Item::new(id), ticket)
      .expect("send");
    stubs.push((id, stub));
  }
  settle().await;
  for (id, stub) in &stubs {
    assert_eq!(stub.outcome(), Some(Ok(id * 10)), "item {id} answered");
  }
  assert!(producer.give_up(&Address::new(4_u64)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!((report.finished(), report.detached()), (2, 0));

  let mut hooks = lock(&finished).clone();
  hooks.sort_unstable();
  assert_eq!(hooks, [vec![10], vec![20]]);

  let mut sent: Vec<_> = below.sent().into_iter().map(|(_, out)| out).collect();
  sent.sort_unstable();
  assert_eq!(sent, [(10, 1), (20, 1)]);

  let entries = log.entries();
  let tails: Vec<_> = entries
    .iter()
    .filter(|entry| matches!(entry, Entry::Tail(_)))
    .collect();
  assert_eq!(tails.len(), 2, "two tails total: {entries:?}");
  let stopped = Fate::GivenUp(OutcomeKind::Stopped);
  for origin in [10_u64, 20] {
    let tail = entries
      .iter()
      .position(|entry| matches!(entry, Entry::Tail(f) if f.origin == origin));
    let ended = entries.iter().position(
      |entry| matches!(entry, Entry::Ended(fate, f) if *fate == stopped && f.origin == origin),
    );
    assert!(
      matches!((tail, ended), (Some(tail), Some(ended)) if tail < ended),
      "tail stands before its stream's ended for item {origin}: {entries:?}"
    );
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn pipelined_a_blamed_items_fingerprint_quarantines_its_like() {
  struct FingerprintPipelinedBuild;
  struct FingerprintPipelinedWork;

  impl Build for FingerprintPipelinedBuild {
    type State = FingerprintPipelinedWork;
    type Error = core::convert::Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FingerprintPipelinedWork)
    }
  }

  impl Pipelined for FingerprintPipelinedWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      if item.id == 1 {
        panic!("poisoned pipelined item");
      }
      Ok(item.id)
    }

    fn advance(
      &mut self,
      _stream: &mut (),
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let val = prepared.expect("prepare succeeded");
      turn.answer(val).expect("answer succeeds");
      Ok(())
    }

    fn fingerprint(item: &Self::Item) -> Option<crate::Fingerprint> {
      crate::fixtures::fingerprint(item)
    }
  }

  let stepper = Stepper::install(102);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let opts = resolve_pipelined_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    8,
    Some(2),
    None,
  );
  let (team, producer) = pipelined::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(FingerprintPipelinedBuild, below.edge(), EventLog::new()).with_stepper(&stepper),
  )
  .await
  .expect("pipelined launch succeeds")
  .into_parts();

  // Item 1 panics in prepare and is blamed, quarantining fingerprint 7.
  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1).with_fingerprint(7), t1)
    .expect("send 1");
  settle().await;
  advance_secs(1).await;
  assert!(matches!(
    s1.outcome(),
    Some(Err(Unanswered::Blamed(loss))) if loss.kind() == LossKind::Panicked
  ));
  assert_eq!(team.snapshot().quarantined(), 1);

  // Item 2 carries the same fingerprint on a fresh stream and is refused as Quarantined.
  let (t2, _s2) = Ticket::new(2, &log);
  let returned = producer
    .reserve(&Address::new(2_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2).with_fingerprint(7), t2)
    .expect_err("quarantined fingerprint must be refused");
  assert!(matches!(
    returned.refused(),
    Refused::Quarantined(loss) if loss.kind() == LossKind::Panicked
  ));

  // Item 3 carries a distinct fingerprint and succeeds on the rebuilt member.
  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(3_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 3")
    .send(Item::new(3).with_fingerprint(8), t3)
    .expect("send 3");
  settle().await;
  assert_eq!(s3.outcome(), Some(Ok(3)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_pipelined_a_blamed_items_fingerprint_quarantines_its_like() {
  struct FingerprintTaskPipelinedBuild;
  struct FingerprintTaskPipelinedWork;

  impl AsyncBuild for FingerprintTaskPipelinedBuild {
    type State = FingerprintTaskPipelinedWork;
    type Error = core::convert::Infallible;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FingerprintTaskPipelinedWork)
    }
  }

  impl AsyncPipelined for FingerprintTaskPipelinedWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();
    type Prepared = u64;

    async fn prepare(&mut self, item: &Self::Item) -> Result<Self::Prepared, Fault<Self::Fault>> {
      if item.id == 1 {
        panic!("poisoned pipelined task item");
      }
      Ok(item.id)
    }

    async fn advance(
      &mut self,
      _stream: &mut (),
      prepared: Result<Self::Prepared, Self::Fault>,
      turn: &mut pipelined::AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let val = prepared.expect("prepare succeeded");
      turn.answer(val).expect("answer succeeds");
      Ok(())
    }

    fn fingerprint(item: &Self::Item) -> Option<crate::Fingerprint> {
      crate::fixtures::fingerprint(item)
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let opts = resolve_pipelined_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    8,
    Some(2),
    None,
  );
  let (team, producer) = pipelined::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(FingerprintTaskPipelinedBuild, below.edge(), EventLog::new()),
  )
  .await
  .expect("pipelined tasks launch succeeds")
  .into_parts();

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1).with_fingerprint(7), t1)
    .expect("send 1");
  settle().await;
  advance_secs(1).await;
  assert!(matches!(
    s1.outcome(),
    Some(Err(Unanswered::Blamed(loss))) if loss.kind() == LossKind::Panicked
  ));
  assert_eq!(team.snapshot().quarantined(), 1);

  let (t2, _s2) = Ticket::new(2, &log);
  let returned = producer
    .reserve(&Address::new(2_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2).with_fingerprint(7), t2)
    .expect_err("quarantined fingerprint must be refused");
  assert!(matches!(
    returned.refused(),
    Refused::Quarantined(loss) if loss.kind() == LossKind::Panicked
  ));

  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(3_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 3")
    .send(Item::new(3).with_fingerprint(8), t3)
    .expect("send 3");
  settle().await;
  assert_eq!(s3.outcome(), Some(Ok(3)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn build_timeout_refuses_launch_and_times_out_rebuild() {
  // Part A: a launch whose first build exceeds build_timeout is refused as BuildFailure::TimedOut.
  {
    let stepper = Stepper::install(103);
    let stall_gate = stepper.gate();
    let mut stall_guard = OpenOnDrop::new(stall_gate.clone());
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let build = FnBuild::new(move |_| {
      stall_gate.wait();
      Ok(FnWork::<(u64, u64)>::new(|_turn| Ok(())))
    });
    let resolved = resolve_opts(
      team_opts(1, Limit::Unlimited, Limit::After(Duration::from_secs(3))),
      1,
      1,
      8,
    );
    let parts = Parts::new(build, below.edge(), EventLog::new()).with_stepper(&stepper);
    let mut launch = pin!(pooled::threads::<_, _, Ticket, _, _, _>(
      TokioRuntime,
      resolved,
      parts,
    ));
    assert!(
      poll_fn(|cx| Poll::Ready(launch.as_mut().poll(cx)))
        .await
        .is_pending(),
      "stalled build must keep launch pending"
    );
    advance_secs(4).await;
    let Err(unstaffed) = launch.await else {
      panic!("timed-out first build must refuse launch");
    };
    let LaunchFailure::Member(failure) = unstaffed.cause() else {
      panic!(
        "expected LaunchFailure::Member, got {:?}",
        unstaffed.cause()
      );
    };
    assert_eq!(failure.member(), MemberIndex::new(0));
    assert!(
      matches!(failure.cause(), BuildFailure::TimedOut(d) if *d == Duration::from_secs(3)),
      "expected BuildFailure::TimedOut(3s), got {:?}",
      failure.cause()
    );
    stall_guard.open();
    settle().await;
  }

  // Part B: a rebuild that stalls past build_timeout emits LossKind::BuildTimedOut and recovers.
  {
    let stepper = Stepper::install(104);
    let rebuild_gate = stepper.gate();
    let mut rebuild_guard = OpenOnDrop::new(rebuild_gate.clone());
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let build = FnBuild::new(move |who: Member| {
      if who == member(0, 1) {
        rebuild_gate.wait();
      }
      Ok(FnWork::<(u64, u64)>::new(move |turn| {
        for (at, item) in turn.items().iter().enumerate() {
          if item.id == 1 && who == member(0, 0) {
            return Err(Fault::Fatal("trigger rebuild"));
          }
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }))
    });
    let team = team_opts(2, Limit::Unlimited, Limit::After(Duration::from_secs(3)))
      .with_backoff(Duration::from_secs(1));
    let resolved = resolve_opts(team, 1, 1, 8);
    let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
    let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;

    stepper.hold(member(1, 0));
    let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    settle().await;
    advance_secs(4).await;

    assert!(
      observer.losses().iter().any(|r| {
        r.loss().member() == member(0, 1) && r.loss().kind() == LossKind::BuildTimedOut
      }),
      "expected LossKind::BuildTimedOut on gen 1: {:?}",
      observer.losses()
    );
    assert!(
      observer
        .out_of_service()
        .iter()
        .any(|s| s.member() == member(0, 1)),
      "timed-out thread build must report OutOfService"
    );

    rebuild_guard.open();
    advance_secs(4).await;
    assert!(
      observer.built().iter().any(|b| b.member() == member(0, 2)),
      "gen 2 must build after timed-out gen 1 returns"
    );

    let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    settle().await;
    assert_eq!(s2.outcome(), Some(Ok(2)));

    stepper.let_run(member(1, 0));
    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_build_timeout_refuses_launch_and_times_out_rebuild() {
  struct TimedTaskBuild {
    stall_member: Member,
    stall_gate: AsyncGate,
  }

  struct TimedTaskWork {
    who: Member,
  }

  impl AsyncBuild for TimedTaskBuild {
    type State = TimedTaskWork;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      if who == self.stall_member {
        self.stall_gate.wait().await;
      }
      Ok(TimedTaskWork { who })
    }
  }

  impl AsyncWork for TimedTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 1 && self.who == member(0, 0) {
          return Err(Fault::Fatal("trigger task rebuild"));
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  // Part A: launch build timeout.
  {
    let stall_gate = AsyncGate::new();
    let mut stall_guard = OpenAsyncOnDrop::new(stall_gate.clone());
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let resolved = resolve_opts(
      team_opts(1, Limit::Unlimited, Limit::After(Duration::from_secs(3))),
      1,
      1,
      8,
    );
    let parts = Parts::new(
      TimedTaskBuild {
        stall_member: member(0, 0),
        stall_gate,
      },
      below.edge(),
      EventLog::new(),
    );
    let mut launch = pin!(pooled::tasks::<_, _, Ticket, _, _, _>(
      TokioRuntime,
      resolved,
      parts,
    ));
    assert!(
      poll_fn(|cx| Poll::Ready(launch.as_mut().poll(cx)))
        .await
        .is_pending(),
      "stalled async build must keep launch pending"
    );
    advance_secs(4).await;
    let Err(unstaffed) = launch.await else {
      panic!("timed-out async first build must refuse launch");
    };
    let LaunchFailure::Member(failure) = unstaffed.cause() else {
      panic!(
        "expected LaunchFailure::Member, got {:?}",
        unstaffed.cause()
      );
    };
    assert_eq!(failure.member(), MemberIndex::new(0));
    assert!(
      matches!(failure.cause(), BuildFailure::TimedOut(d) if *d == Duration::from_secs(3)),
      "expected BuildFailure::TimedOut(3s), got {:?}",
      failure.cause()
    );
    stall_guard.open();
    settle().await;
  }

  // Part B: rebuild build timeout cancels stalled gen 1, reports BuildTimedOut, and builds gen 2.
  {
    let stall_gate = AsyncGate::new();
    let mut stall_guard = OpenAsyncOnDrop::new(stall_gate.clone());
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let team = team_opts(1, Limit::Unlimited, Limit::After(Duration::from_secs(3)))
      .with_backoff(Duration::from_secs(1));
    let resolved = resolve_opts(team, 1, 1, 8);
    let parts = Parts::new(
      TimedTaskBuild {
        stall_member: member(0, 1),
        stall_gate,
      },
      below.edge(),
      observer.clone(),
    );
    let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;

    let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    settle().await;
    advance_secs(4).await;
    assert!(
      observer.losses().iter().any(|r| {
        r.loss().member() == member(0, 1) && r.loss().kind() == LossKind::BuildTimedOut
      }),
      "expected LossKind::BuildTimedOut on task gen 1: {:?}",
      observer.losses()
    );

    advance_secs(4).await;
    assert!(
      observer.built().iter().any(|b| b.member() == member(0, 2)),
      "gen 2 must build after cancelled task build"
    );
    let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    settle().await;
    assert_eq!(s2.outcome(), Some(Ok(2)));

    stall_guard.open();
    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn build_panic_refuses_launch_and_poisons_rebuild() {
  use crate::test_util::{BuildAct, ScriptedBuild};

  // Part A: build panic during launch refuses with BuildFailure::Panicked.
  {
    let stepper = Stepper::install(105);
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let build = ScriptedBuild::new(answer_build()).at(member(0, 0), BuildAct::Panic);
    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
    let parts = Parts::new(build, below.edge(), EventLog::new()).with_stepper(&stepper);
    let Err(unstaffed) =
      pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts).await
    else {
      panic!("panicking build must refuse launch");
    };
    let LaunchFailure::Member(failure) = unstaffed.cause() else {
      panic!(
        "expected LaunchFailure::Member, got {:?}",
        unstaffed.cause()
      );
    };
    assert_eq!(failure.member(), MemberIndex::new(0));
    assert!(
      matches!(failure.cause(), BuildFailure::Panicked(msg) if msg.as_str().contains("the script panicked")),
      "expected BuildFailure::Panicked, got {:?}",
      failure.cause()
    );
  }

  // Part B: build panic during rebuild retires that member Panicked and poisons the other member.
  {
    let stepper = Stepper::install(106);
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let inner = FnBuild::new(move |who: Member| {
      Ok(FnWork::<(u64, u64)>::new(move |turn| {
        for (at, item) in turn.items().iter().enumerate() {
          if (item.id == 1 && who == member(0, 0)) || (item.id == 2 && who == member(1, 0)) {
            return Err(Fault::Fatal("lose state"));
          }
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }))
    });
    let build = ScriptedBuild::new(inner).at(member(0, 1), BuildAct::Panic);
    let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
    let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
    let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;

    stepper.hold(member(1, 0));
    let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    settle().await;
    advance_secs(1).await;
    assert!(
      observer.retired().iter().any(|r| {
        r.member() == member(0, 1) && matches!(r.cause(), RetirementCause::Panicked(_))
      }),
      "member 0 gen 1 must retire Panicked: {:?}",
      observer.retired()
    );

    stepper.let_run(member(1, 0));
    let _s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    settle().await;
    advance_secs(1).await;
    assert!(
      observer
        .retired()
        .iter()
        .any(|r| r.member() == member(1, 0) && *r.cause() == RetirementCause::Poisoned),
      "member 1 must retire Poisoned: {:?}",
      observer.retired()
    );
    assert!(
      observer.died().is_some_and(|d| {
        matches!(d.cause(), DeathCause::Retired(r) if *r.cause() == RetirementCause::Poisoned)
      }),
      "team must die from Poisoned retirement: {:?}",
      observer.died()
    );

    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_build_panic_refuses_launch_and_poisons_rebuild() {
  use crate::test_util::{BuildAct, ScriptedBuild};

  struct LoseTaskWork {
    who: Member,
    m0_gate: AsyncGate,
    m1_gate: AsyncGate,
  }

  struct GatedLoseTaskBuild {
    m0_gate: AsyncGate,
    m1_gate: AsyncGate,
  }

  impl AsyncBuild for GatedLoseTaskBuild {
    type State = LoseTaskWork;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(LoseTaskWork {
        who,
        m0_gate: self.m0_gate.clone(),
        m1_gate: self.m1_gate.clone(),
      })
    }
  }

  impl AsyncWork for LoseTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id >= 100 {
          if self.who == member(0, 0) {
            self.m0_gate.wait().await;
          } else {
            self.m1_gate.wait().await;
          }
          let _ = turn.answer(at, item.id);
          continue;
        }
        if (item.id == 1 && self.who == member(0, 0)) || (item.id == 2 && self.who == member(1, 0))
        {
          return Err(Fault::Fatal("lose task state"));
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  // Part A: async build panic during launch refuses with BuildFailure::Panicked.
  {
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let build = ScriptedBuild::new(async_answer_build()).at(member(0, 0), BuildAct::Panic);
    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
    let parts = Parts::new(build, below.edge(), EventLog::new());
    let Err(unstaffed) =
      pooled::tasks::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts).await
    else {
      panic!("panicking async build must refuse launch");
    };
    let LaunchFailure::Member(failure) = unstaffed.cause() else {
      panic!(
        "expected LaunchFailure::Member, got {:?}",
        unstaffed.cause()
      );
    };
    assert_eq!(failure.member(), MemberIndex::new(0));
    assert!(
      matches!(failure.cause(), BuildFailure::Panicked(msg) if msg.as_str().contains("the script panicked")),
      "expected BuildFailure::Panicked, got {:?}",
      failure.cause()
    );
  }

  // Part B: async build panic during rebuild retires Panicked and poisons the other member.
  {
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let m0_gate = AsyncGate::new();
    let mut m0_guard = OpenAsyncOnDrop::new(m0_gate.clone());
    let m1_gate = AsyncGate::new();
    let mut m1_guard = OpenAsyncOnDrop::new(m1_gate.clone());
    let build =
      ScriptedBuild::new(GatedLoseTaskBuild { m0_gate, m1_gate }).at(member(0, 1), BuildAct::Panic);
    let resolved = resolve_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
    let parts = Parts::new(build, below.edge(), observer.clone());
    let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;

    // Occupy both members on setup items, then release member 0 alone while member 1 stays gated.
    let _s100 = send_item(&producer, Priority::Interactive, 100, &log).await;
    let _s101 = send_item(&producer, Priority::Interactive, 101, &log).await;
    settle().await;
    m0_guard.open();
    settle().await;

    // Member 0 takes item 1, loses state, and gen 1 panics in build.
    let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    settle().await;
    advance_secs(1).await;
    assert!(
      observer.retired().iter().any(|r| {
        r.member() == member(0, 1) && matches!(r.cause(), RetirementCause::Panicked(_))
      }),
      "task member 0 gen 1 must retire Panicked: {:?}",
      observer.retired()
    );

    m1_guard.open();
    settle().await;
    let _s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    settle().await;
    advance_secs(1).await;
    assert!(
      observer
        .retired()
        .iter()
        .any(|r| r.member() == member(1, 0) && *r.cause() == RetirementCause::Poisoned),
      "task member 1 must retire Poisoned: {:?}",
      observer.retired()
    );
    assert!(
      observer.died().is_some_and(|d| {
        matches!(d.cause(), DeathCause::Retired(r) if *r.cause() == RetirementCause::Poisoned)
      }),
      "task team must die from Poisoned retirement: {:?}",
      observer.died()
    );

    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn rebuild_spawn_failure_reports_unspawned_loss() {
  use crate::{
    body::Works,
    cell::LateMarks,
    claim::LateLends,
    driver::{DriverMode, Reach, SpawnError, ThreadMode},
    event::observed,
    fact::Fact,
    launch::{BuiltChannel, LaunchParts, PART_TAKEN, launch},
    member::LaunchSlot,
    policy::TeamPolicy,
    pooled::{Band, Caps, Inlet},
    quarantine::Quarantine,
    record::Record,
    requests::ServiceCell,
    supervisor::MemberKind,
    team::{ChannelReadings, ChannelSnapshot, StreamReadings},
    ways::{Pool, Ways},
  };

  struct FailRebuildSpawnMode<B, C>(core::marker::PhantomData<fn() -> (B, C)>);

  impl<B, C, W> DriverMode<W> for FailRebuildSpawnMode<B, C>
  where
    B: Send + Sync + 'static,
    ThreadMode<B, C>: DriverMode<W, Build = B>,
    W: Ways,
  {
    type Build = <ThreadMode<B, C> as DriverMode<W>>::Build;
    type Output = <ThreadMode<B, C> as DriverMode<W>>::Output;
    type Error = <ThreadMode<B, C> as DriverMode<W>>::Error;

    fn kind() -> MemberKind {
      MemberKind::Thread
    }

    fn fingerprint(item: &W::Item) -> Option<crate::Fingerprint> {
      <ThreadMode<B, C> as DriverMode<W>>::fingerprint(item)
    }

    fn spawn<R, D>(
      member: Member,
      options: &TeamOptions,
      way: &W,
      services: crate::sync::Arc<ServiceCell>,
      quarantine: crate::sync::Arc<Quarantine>,
      flusher: Waker,
      late: crate::sync::Arc<LateMarks<<W::Claim as Claim>::Origin>>,
      lends: crate::sync::Arc<LateLends<W::Claim>>,
      record: crate::sync::Arc<Record>,
      facts: futures_channel::mpsc::UnboundedSender<Fact>,
      observer: std::sync::Arc<dyn crate::Observer>,
      build: std::sync::Arc<Self::Build>,
      launch_error: Option<crate::sync::Arc<LaunchSlot<Self::Error>>>,
      stepper: Option<&std::sync::Arc<crate::stepper::Core>>,
    ) -> Result<
      (
        Reach<W::Cells, W::Claim, D>,
        Option<
          <<R as agnostic_lite::RuntimeLite>::Spawner as agnostic_lite::AsyncSpawner>::JoinHandle<
            (),
          >,
        >,
      ),
      SpawnError,
    >
    where
      R: agnostic_lite::RuntimeLite,
      D: Downstream<<W::Claim as Claim>::Origin, Self::Output>,
    {
      if member.generation().get() == 1 {
        return Err(SpawnError::Io(io::Error::other("rebuild thread refused")));
      }
      <ThreadMode<B, C> as DriverMode<W>>::spawn::<R, D>(
        member,
        options,
        way,
        services,
        quarantine,
        flusher,
        late,
        lends,
        record,
        facts,
        observer,
        build,
        launch_error,
        stepper,
      )
    }
  }

  struct EmptyView;
  impl ChannelSnapshot for EmptyView {
    fn snapshot(&self) -> ChannelReadings {
      ChannelReadings {
        suspects: 0,
        lanes: Vec::new(),
        streams: StreamReadings::default(),
      }
    }
  }

  struct LoseGenZeroBuild;

  impl Build for LoseGenZeroBuild {
    type State = FnWork<(u64, u64)>;
    type Error = &'static str;

    fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FnWork::<(u64, u64)>::new(move |turn| {
        for (at, item) in turn.items().iter().enumerate() {
          if item.id == 2 && who == member(0, 0) {
            return Err(Fault::Fatal("lose gen 0"));
          }
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }))
    }
  }

  let stepper = Stepper::install(107);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let opts = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_backoff(Duration::from_secs(1)),
    1,
    1,
    8,
  );
  let parts = Parts::new(LoseGenZeroBuild, below.edge(), observer.clone()).with_stepper(&stepper);

  type Mode = FailRebuildSpawnMode<LoseGenZeroBuild, Works<FnWork<(u64, u64)>>>;
  type Way = Pool<Item, Ticket, Priority, TeamPolicy<Band<Priority>>>;

  let staffed = launch::<TokioRuntime, Mode, Way, _, _, _>(
    TokioRuntime,
    opts.team(),
    opts.width(),
    parts,
    |shared: LaunchParts<Ticket>, observer_slot: &mut crate::held::Held<EventLog>| {
      let policy = TeamPolicy::new(
        shared.clock,
        |band| match band {
          Band::Work(lane) => opts.pass_limit(lane),
          Band::Wake | Band::Suspect => None,
        },
        |band| match band {
          Band::Work(lane) => opts.max_wait(lane),
          Band::Wake | Band::Suspect => None,
        },
      );
      let (tx, rx) = fairlane::channel_with(opts.bands().clone(), policy.clone())
        .map_err(|_| LaunchFailure::Queue)?;
      let caps = crate::sync::Arc::new(Caps::new(&opts));
      let obs = observed(observer_slot.take().expect(PART_TAKEN), opts.team().label());
      let inlet = crate::sync::Arc::new(Inlet::new(
        tx.clone(),
        crate::sync::Arc::clone(&shared.record),
        shared.quarantine,
        <Mode as DriverMode<Way>>::fingerprint,
        std::sync::Arc::clone(&obs),
      ));
      let way = Pool::new(
        tx,
        rx,
        crate::sync::Arc::clone(&caps),
        crate::sync::Arc::clone(&inlet),
        shared.record,
      );
      Ok(BuiltChannel {
        way,
        producer: (inlet, shared.token),
        snapshot: std::sync::Arc::new(EmptyView),
        observer: obs,
      })
    },
  )
  .await
  .expect("launch succeeds");

  let (team, (inlet, token)) = staffed.into_parts();
  settle().await;

  let (t1, s1) = Ticket::new(1, &log);
  let permit = inlet.reserve(Priority::Batch).await.expect("reserve 1");
  inlet.send(permit, Item::new(1), t1).expect("send 1");
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));

  let (t2, s2) = Ticket::new(2, &log);
  let permit = inlet.reserve(Priority::Batch).await.expect("reserve 2");
  inlet.send(permit, Item::new(2), t2).expect("send 2");
  settle().await;
  advance_secs(1).await;

  assert!(
    observer.losses().iter().any(|r| {
      r.loss().member() == member(0, 1)
        && r.loss().kind() == LossKind::Unspawned
        && r
          .loss()
          .reason()
          .as_str()
          .contains("rebuild thread refused")
    }),
    "rebuild spawn Io error must emit LossKind::Unspawned: {:?}",
    observer.losses()
  );

  // Backoff passes; gen 2 spawns, builds, and serves a fresh item.
  advance_secs(3).await;
  assert!(
    observer.built().iter().any(|b| b.member() == member(0, 2)),
    "gen 2 must build after unspawned gen 1"
  );
  let _ = s2.outcome();
  let (t3, s3) = Ticket::new(3, &log);
  let permit = inlet.reserve(Priority::Batch).await.expect("reserve 3");
  inlet.send(permit, Item::new(3), t3).expect("send 3");
  settle().await;
  assert_eq!(s3.outcome(), Some(Ok(3)));

  drop(token);
  drop(inlet);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn parts_with_clock_drives_lane_max_wait() {
  let stepper = Stepper::install(126);
  let clock = fairlane::ManualClock::new();
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));

  let order_b = Arc::clone(&order);
  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    let order = Arc::clone(&order_b);
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 0 {
          gate.wait();
        } else {
          lock(&order).push(item.id);
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let lane = fairlane::LaneOptions::new(nz(8));
  let resolved = pooled::Options::new(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    fairlane::Options::from_fn(|_| lane),
  )
  .with_batch(Priority::Interactive, nz(1))
  .with_batch(Priority::Batch, nz(1))
  .with_pass_limit(Priority::Interactive, None)
  .with_pass_limit(Priority::Batch, None)
  .with_max_wait(Priority::Interactive, None)
  .with_max_wait(Priority::Batch, Some(Duration::from_secs(5)))
  .resolve(&crate::Machine::with_cores(nz(1)))
  .expect("options resolve");

  // Install `with_clock` after `with_stepper` so only advancing `clock` ages the lane policy.
  let parts = Parts::new(build, below.edge(), EventLog::new())
    .with_stepper(&stepper)
    .with_clock(clock.clone());
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let s0 = send_item(&producer, Priority::Batch, 0, &log).await;
  settle().await;

  // Queue two Interactive items and one Batch item while the member is held at clock = 0.
  let s1 = send_item(&producer, Priority::Interactive, 1, &log).await;
  let s2 = send_item(&producer, Priority::Interactive, 2, &log).await;
  let s10 = send_item(&producer, Priority::Batch, 10, &log).await;

  // Advance the manual clock past Batch's 5s max_wait (zero wall-clock waiting).
  clock.advance(Duration::from_secs(6));
  gate_guard.open();
  settle().await;

  assert_eq!(s0.outcome(), Some(Ok(0)));
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(s10.outcome(), Some(Ok(10)));
  let seen = lock(&order).clone();
  assert_eq!(
    seen[0], 10,
    "Batch item aged past max_wait on manual clock must preempt Interactive: {seen:?}"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_parts_with_clock_drives_lane_max_wait() {
  struct ClockTaskBuild {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }
  struct ClockTaskWork {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }

  impl AsyncBuild for ClockTaskBuild {
    type State = ClockTaskWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(ClockTaskWork {
        gate: self.gate.clone(),
        order: Arc::clone(&self.order),
      })
    }
  }

  impl AsyncWork for ClockTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 0 {
          self.gate.wait().await;
        } else {
          lock(&self.order).push(item.id);
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  let clock = fairlane::ManualClock::new();
  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let lane = fairlane::LaneOptions::new(nz(8));
  let resolved = pooled::Options::new(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    fairlane::Options::from_fn(|_| lane),
  )
  .with_batch(Priority::Interactive, nz(1))
  .with_batch(Priority::Batch, nz(1))
  .with_pass_limit(Priority::Interactive, None)
  .with_pass_limit(Priority::Batch, None)
  .with_max_wait(Priority::Interactive, None)
  .with_max_wait(Priority::Batch, Some(Duration::from_secs(5)))
  .resolve(&crate::Machine::with_cores(nz(1)))
  .expect("options resolve");

  let parts = Parts::new(
    ClockTaskBuild {
      gate,
      order: Arc::clone(&order),
    },
    below.edge(),
    EventLog::new(),
  )
  .with_clock(clock.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let s0 = send_item(&producer, Priority::Batch, 0, &log).await;
  settle().await;
  let s1 = send_item(&producer, Priority::Interactive, 1, &log).await;
  let s2 = send_item(&producer, Priority::Interactive, 2, &log).await;
  let s10 = send_item(&producer, Priority::Batch, 10, &log).await;

  clock.advance(Duration::from_secs(6));
  gate_guard.open();
  settle().await;

  assert_eq!(s0.outcome(), Some(Ok(0)));
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(s10.outcome(), Some(Ok(10)));
  let seen = lock(&order).clone();
  assert_eq!(
    seen[0], 10,
    "Batch item aged past max_wait on manual clock must preempt Interactive: {seen:?}"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn scripted_build_refuse_and_panic_variants() {
  use crate::test_util::{BuildAct, ScriptedBuild};

  // Threads: BuildAct::Refuse(Never) refuses launch with BuildFailure::Refused.
  {
    let stepper = Stepper::install(108);
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let build = ScriptedBuild::new(answer_build())
      .at(member(0, 0), BuildAct::Refuse(Unbuilt::Never("permanent")));
    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
    let parts = Parts::new(build, below.edge(), EventLog::new()).with_stepper(&stepper);
    let Err(unstaffed) =
      pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts).await
    else {
      panic!("BuildAct::Refuse(Never) must refuse launch");
    };
    let LaunchFailure::Member(failure) = unstaffed.cause() else {
      panic!(
        "expected LaunchFailure::Member, got {:?}",
        unstaffed.cause()
      );
    };
    assert!(matches!(
      failure.cause(),
      BuildFailure::Refused(err) if *err == "permanent"
    ));
  }

  // Threads: BuildAct::Refuse(Later) on rebuild emits LossKind::Unbuilt and recovers on gen 2.
  {
    let stepper = Stepper::install(109);
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let inner = FnBuild::new(move |who: Member| {
      Ok(FnWork::<(u64, u64)>::new(move |turn| {
        for (at, item) in turn.items().iter().enumerate() {
          if item.id == 1 && who == member(0, 0) {
            return Err(Fault::Fatal("lose gen 0"));
          }
          let _ = turn.answer(at, item.id);
        }
        Ok(())
      }))
    });
    let build =
      ScriptedBuild::new(inner).at(member(0, 1), BuildAct::Refuse(Unbuilt::Later("transient")));
    let resolved = resolve_opts(
      team_opts(1, Limit::Unlimited, Limit::Unlimited).with_backoff(Duration::from_secs(1)),
      1,
      1,
      8,
    );
    let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
    let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;
    let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    settle().await;
    advance_secs(3).await;
    assert!(observer.losses().iter().any(|r| {
      r.loss().member() == member(0, 1)
        && r.loss().kind() == LossKind::Unbuilt
        && r.loss().reason().as_str().contains("transient")
    }));
    let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    settle().await;
    assert_eq!(s2.outcome(), Some(Ok(2)));
    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_scripted_build_refuse_and_panic_variants() {
  use crate::test_util::{BuildAct, ScriptedBuild};

  struct LoseOnceTaskBuild;
  struct LoseOnceTaskWork(Member);

  impl AsyncBuild for LoseOnceTaskBuild {
    type State = LoseOnceTaskWork;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(LoseOnceTaskWork(who))
    }
  }

  impl AsyncWork for LoseOnceTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 1 && self.0 == member(0, 0) {
          return Err(Fault::Fatal("lose task gen 0"));
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  // Tasks: BuildAct::Refuse(Never) refuses launch with BuildFailure::Refused.
  {
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let build = ScriptedBuild::new(async_answer_build())
      .at(member(0, 0), BuildAct::Refuse(Unbuilt::Never("permanent")));
    let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
    let parts = Parts::new(build, below.edge(), EventLog::new());
    let Err(unstaffed) =
      pooled::tasks::<_, _, Ticket, _, _, _>(TokioRuntime, resolved, parts).await
    else {
      panic!("BuildAct::Refuse(Never) must refuse async launch");
    };
    let LaunchFailure::Member(failure) = unstaffed.cause() else {
      panic!(
        "expected LaunchFailure::Member, got {:?}",
        unstaffed.cause()
      );
    };
    assert!(matches!(
      failure.cause(),
      BuildFailure::Refused(err) if *err == "permanent"
    ));
  }

  // Tasks: BuildAct::Refuse(Later) on rebuild emits LossKind::Unbuilt and recovers on gen 2.
  {
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let build = ScriptedBuild::new(LoseOnceTaskBuild)
      .at(member(0, 1), BuildAct::Refuse(Unbuilt::Later("transient")));
    let resolved = resolve_opts(
      team_opts(1, Limit::Unlimited, Limit::Unlimited).with_backoff(Duration::from_secs(1)),
      1,
      1,
      8,
    );
    let parts = Parts::new(build, below.edge(), observer.clone());
    let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;
    let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    settle().await;
    advance_secs(3).await;
    assert!(observer.losses().iter().any(|r| {
      r.loss().member() == member(0, 1)
        && r.loss().kind() == LossKind::Unbuilt
        && r.loss().reason().as_str().contains("transient")
    }));
    let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    settle().await;
    assert_eq!(s2.outcome(), Some(Ok(2)));
    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn live_set_pass_limit_promotes_starved_lane() {
  let stepper = Stepper::install(110);
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));

  let order_b = Arc::clone(&order);
  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    let order = Arc::clone(&order_b);
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 0 {
          gate.wait();
        } else {
          lock(&order).push(item.id);
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let lane = fairlane::LaneOptions::new(nz(8));
  let resolved = pooled::Options::new(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    fairlane::Options::from_fn(|_| lane),
  )
  .with_batch(Priority::Interactive, nz(1))
  .with_batch(Priority::Batch, nz(1))
  .with_pass_limit(Priority::Interactive, None)
  .with_pass_limit(Priority::Batch, None)
  .with_max_wait(Priority::Interactive, None)
  .with_max_wait(Priority::Batch, None)
  .resolve(&crate::Machine::with_cores(nz(1)))
  .expect("options resolve");

  let parts = Parts::new(build, below.edge(), EventLog::new()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let s0 = send_item(&producer, Priority::Batch, 0, &log).await;
  settle().await;
  let s1 = send_item(&producer, Priority::Interactive, 1, &log).await;
  let s2 = send_item(&producer, Priority::Interactive, 2, &log).await;
  let s3 = send_item(&producer, Priority::Interactive, 3, &log).await;
  let s10 = send_item(&producer, Priority::Batch, 10, &log).await;

  // Set pass_limit = 1 live on Batch: after Interactive passes Batch once, Batch must run next.
  producer
    .live()
    .set_pass_limit(Priority::Batch, NonZeroU32::new(1));
  gate_guard.open();
  settle().await;

  for (id, stub) in [(0, s0), (1, s1), (2, s2), (3, s3), (10, s10)] {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
  assert_eq!(
    *lock(&order),
    vec![1, 10, 2, 3],
    "live pass_limit=1 must promote Batch after one pass"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_live_set_pass_limit_promotes_starved_lane() {
  struct OrderTaskBuild {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }
  struct OrderTaskWork {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }

  impl AsyncBuild for OrderTaskBuild {
    type State = OrderTaskWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(OrderTaskWork {
        gate: self.gate.clone(),
        order: Arc::clone(&self.order),
      })
    }
  }

  impl AsyncWork for OrderTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 0 {
          self.gate.wait().await;
        } else {
          lock(&self.order).push(item.id);
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let lane = fairlane::LaneOptions::new(nz(8));
  let resolved = pooled::Options::new(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    fairlane::Options::from_fn(|_| lane),
  )
  .with_batch(Priority::Interactive, nz(1))
  .with_batch(Priority::Batch, nz(1))
  .with_pass_limit(Priority::Interactive, None)
  .with_pass_limit(Priority::Batch, None)
  .with_max_wait(Priority::Interactive, None)
  .with_max_wait(Priority::Batch, None)
  .resolve(&crate::Machine::with_cores(nz(1)))
  .expect("options resolve");

  let parts = Parts::new(
    OrderTaskBuild {
      gate,
      order: Arc::clone(&order),
    },
    below.edge(),
    EventLog::new(),
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let s0 = send_item(&producer, Priority::Batch, 0, &log).await;
  settle().await;
  let s1 = send_item(&producer, Priority::Interactive, 1, &log).await;
  let s2 = send_item(&producer, Priority::Interactive, 2, &log).await;
  let s3 = send_item(&producer, Priority::Interactive, 3, &log).await;
  let s10 = send_item(&producer, Priority::Batch, 10, &log).await;

  producer
    .live()
    .set_pass_limit(Priority::Batch, NonZeroU32::new(1));
  gate_guard.open();
  settle().await;

  for (id, stub) in [(0, s0), (1, s1), (2, s2), (3, s3), (10, s10)] {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
  assert_eq!(
    *lock(&order),
    vec![1, 10, 2, 3],
    "task live pass_limit=1 must promote Batch after one pass"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn keyed_live_set_pass_limit_promotes_starved_lane() {
  let stepper = Stepper::install(111);
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));

  let order_b = Arc::clone(&order);
  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    let order = Arc::clone(&order_b);
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let id = turn.items()[0].id;
      if id == 0 {
        gate.wait();
      } else {
        lock(&order).push(id);
      }
      let _ = turn.answer(0, id);
      Ok(())
    }))
  });

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let depths = fairlane::PerLane::from_fn(|_| nz(4));
  let resolved = keyed::Options::new(team_opts(1, Limit::Unlimited, Limit::Unlimited), depths)
    .with_pass_limit(Priority::Interactive, None)
    .with_pass_limit(Priority::Batch, None)
    .with_max_wait(Priority::Interactive, None)
    .with_max_wait(Priority::Batch, None)
    .resolve(&crate::Machine::with_cores(nz(1)))
    .expect("options resolve");

  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    resolved,
    Partitioner::new(),
    Parts::new(build, below.edge(), EventLog::new()).with_stepper(&stepper),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();
  settle().await;

  let (t0, s0) = Ticket::new(0, &log);
  producer
    .reserve(&Address::new(0_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 0")
    .send(Item::new(0), t0)
    .expect("send 0");
  settle().await;

  let mut stubs = Vec::new();
  for (lane, id) in [
    (Priority::Interactive, 1_u64),
    (Priority::Interactive, 2),
    (Priority::Interactive, 3),
    (Priority::Batch, 10),
  ] {
    let (t, s) = Ticket::new(id, &log);
    producer
      .reserve(&Address::new(id).ending(), lane)
      .await
      .expect("reserve")
      .send(Item::new(id), t)
      .expect("send");
    stubs.push((id, s));
  }

  producer
    .live()
    .set_pass_limit(Priority::Batch, NonZeroU32::new(1));
  gate_guard.open();
  settle().await;

  assert_eq!(s0.outcome(), Some(Ok(0)));
  for (id, s) in stubs {
    assert_eq!(s.outcome(), Some(Ok(id)));
  }
  assert_eq!(
    *lock(&order),
    vec![1, 10, 2, 3],
    "keyed live pass_limit=1 must promote Batch stream after one pass"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_live_set_pass_limit_promotes_starved_lane() {
  struct KeyedOrderBuild {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }
  struct KeyedOrderWork {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }

  impl AsyncBuild for KeyedOrderBuild {
    type State = KeyedOrderWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(KeyedOrderWork {
        gate: self.gate.clone(),
        order: Arc::clone(&self.order),
      })
    }
  }

  impl AsyncWork for KeyedOrderWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      if id == 0 {
        self.gate.wait().await;
      } else {
        lock(&self.order).push(id);
      }
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let depths = fairlane::PerLane::from_fn(|_| nz(4));
  let resolved = keyed::Options::new(team_opts(1, Limit::Unlimited, Limit::Unlimited), depths)
    .with_pass_limit(Priority::Interactive, None)
    .with_pass_limit(Priority::Batch, None)
    .with_max_wait(Priority::Interactive, None)
    .with_max_wait(Priority::Batch, None)
    .resolve(&crate::Machine::with_cores(nz(1)))
    .expect("options resolve");

  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    resolved,
    Partitioner::new(),
    Parts::new(
      KeyedOrderBuild {
        gate,
        order: Arc::clone(&order),
      },
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed tasks launch succeeds")
  .into_parts();
  settle().await;

  let (t0, s0) = Ticket::new(0, &log);
  producer
    .reserve(&Address::new(0_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 0")
    .send(Item::new(0), t0)
    .expect("send 0");
  settle().await;

  let mut stubs = Vec::new();
  for (lane, id) in [
    (Priority::Interactive, 1_u64),
    (Priority::Interactive, 2),
    (Priority::Interactive, 3),
    (Priority::Batch, 10),
  ] {
    let (t, s) = Ticket::new(id, &log);
    producer
      .reserve(&Address::new(id).ending(), lane)
      .await
      .expect("reserve")
      .send(Item::new(id), t)
      .expect("send");
    stubs.push((id, s));
  }

  producer
    .live()
    .set_pass_limit(Priority::Batch, NonZeroU32::new(1));
  gate_guard.open();
  settle().await;

  assert_eq!(s0.outcome(), Some(Ok(0)));
  for (id, s) in stubs {
    assert_eq!(s.outcome(), Some(Ok(id)));
  }
  assert_eq!(
    *lock(&order),
    vec![1, 10, 2, 3],
    "task keyed live pass_limit=1 must promote Batch stream after one pass"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn live_set_max_wait_promotes_aged_lane() {
  let stepper = Stepper::install(127);
  let clock = fairlane::ManualClock::new();
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));

  let order_b = Arc::clone(&order);
  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    let order = Arc::clone(&order_b);
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 0 {
          gate.wait();
        } else {
          lock(&order).push(item.id);
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let lane = fairlane::LaneOptions::new(nz(8));
  let resolved = pooled::Options::new(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    fairlane::Options::from_fn(|_| lane),
  )
  .with_batch(Priority::Interactive, nz(1))
  .with_batch(Priority::Batch, nz(1))
  .with_pass_limit(Priority::Interactive, None)
  .with_pass_limit(Priority::Batch, None)
  .with_max_wait(Priority::Interactive, None)
  .with_max_wait(Priority::Batch, None)
  .resolve(&crate::Machine::with_cores(nz(1)))
  .expect("options resolve");

  let parts = Parts::new(build, below.edge(), EventLog::new())
    .with_stepper(&stepper)
    .with_clock(clock.clone());
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let s0 = send_item(&producer, Priority::Batch, 0, &log).await;
  settle().await;

  let s1 = send_item(&producer, Priority::Interactive, 1, &log).await;
  let s2 = send_item(&producer, Priority::Interactive, 2, &log).await;
  let s10 = send_item(&producer, Priority::Batch, 10, &log).await;

  producer
    .live()
    .set_max_wait(Priority::Batch, Some(Duration::from_secs(5)));
  clock.advance(Duration::from_secs(6));
  gate_guard.open();
  settle().await;

  for (id, stub) in [(0, s0), (1, s1), (2, s2), (10, s10)] {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
  assert_eq!(lock(&order)[0], 10, "live set_max_wait must promote Batch");

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_live_set_max_wait_promotes_aged_lane() {
  struct WaitTaskBuild {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }
  struct WaitTaskWork {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }

  impl AsyncBuild for WaitTaskBuild {
    type State = WaitTaskWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(WaitTaskWork {
        gate: self.gate.clone(),
        order: Arc::clone(&self.order),
      })
    }
  }

  impl AsyncWork for WaitTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 0 {
          self.gate.wait().await;
        } else {
          lock(&self.order).push(item.id);
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  let clock = fairlane::ManualClock::new();
  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let lane = fairlane::LaneOptions::new(nz(8));
  let resolved = pooled::Options::new(
    team_opts(1, Limit::Unlimited, Limit::Unlimited),
    fairlane::Options::from_fn(|_| lane),
  )
  .with_batch(Priority::Interactive, nz(1))
  .with_batch(Priority::Batch, nz(1))
  .with_pass_limit(Priority::Interactive, None)
  .with_pass_limit(Priority::Batch, None)
  .with_max_wait(Priority::Interactive, None)
  .with_max_wait(Priority::Batch, None)
  .resolve(&crate::Machine::with_cores(nz(1)))
  .expect("options resolve");

  let parts = Parts::new(
    WaitTaskBuild {
      gate,
      order: Arc::clone(&order),
    },
    below.edge(),
    EventLog::new(),
  )
  .with_clock(clock.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let s0 = send_item(&producer, Priority::Batch, 0, &log).await;
  settle().await;
  let s1 = send_item(&producer, Priority::Interactive, 1, &log).await;
  let s2 = send_item(&producer, Priority::Interactive, 2, &log).await;
  let s10 = send_item(&producer, Priority::Batch, 10, &log).await;

  producer
    .live()
    .set_max_wait(Priority::Batch, Some(Duration::from_secs(5)));
  clock.advance(Duration::from_secs(6));
  gate_guard.open();
  settle().await;

  for (id, stub) in [(0, s0), (1, s1), (2, s2), (10, s10)] {
    assert_eq!(stub.outcome(), Some(Ok(id)));
  }
  assert_eq!(
    lock(&order)[0],
    10,
    "task live set_max_wait must promote Batch"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn keyed_live_set_max_wait_promotes_aged_lane() {
  let stepper = Stepper::install(128);
  let clock = fairlane::ManualClock::new();
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));

  let order_b = Arc::clone(&order);
  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    let order = Arc::clone(&order_b);
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let id = turn.items()[0].id;
      if id == 0 {
        gate.wait();
      } else {
        lock(&order).push(id);
      }
      let _ = turn.answer(0, id);
      Ok(())
    }))
  });

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let depths = fairlane::PerLane::from_fn(|_| nz(4));
  let resolved = keyed::Options::new(team_opts(1, Limit::Unlimited, Limit::Unlimited), depths)
    .with_pass_limit(Priority::Interactive, None)
    .with_pass_limit(Priority::Batch, None)
    .with_max_wait(Priority::Interactive, None)
    .with_max_wait(Priority::Batch, None)
    .resolve(&crate::Machine::with_cores(nz(1)))
    .expect("options resolve");

  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    resolved,
    Partitioner::new(),
    Parts::new(build, below.edge(), EventLog::new())
      .with_stepper(&stepper)
      .with_clock(clock.clone()),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();
  settle().await;

  let (t0, s0) = Ticket::new(0, &log);
  producer
    .reserve(&Address::new(0_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 0")
    .send(Item::new(0), t0)
    .expect("send 0");
  settle().await;

  let mut stubs = Vec::new();
  for (lane, id) in [
    (Priority::Interactive, 1_u64),
    (Priority::Interactive, 2),
    (Priority::Batch, 10),
  ] {
    let (t, s) = Ticket::new(id, &log);
    producer
      .reserve(&Address::new(id).ending(), lane)
      .await
      .expect("reserve")
      .send(Item::new(id), t)
      .expect("send");
    stubs.push((id, s));
  }

  producer
    .live()
    .set_max_wait(Priority::Batch, Some(Duration::from_secs(5)));
  clock.advance(Duration::from_secs(6));
  gate_guard.open();
  settle().await;

  assert_eq!(s0.outcome(), Some(Ok(0)));
  for (id, s) in stubs {
    assert_eq!(s.outcome(), Some(Ok(id)));
  }
  assert_eq!(
    lock(&order)[0],
    10,
    "keyed live set_max_wait must promote Batch stream"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_live_set_max_wait_promotes_aged_lane() {
  struct KeyedWaitBuild {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }
  struct KeyedWaitWork {
    gate: AsyncGate,
    order: Arc<Mutex<Vec<u64>>>,
  }

  impl AsyncBuild for KeyedWaitBuild {
    type State = KeyedWaitWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(KeyedWaitWork {
        gate: self.gate.clone(),
        order: Arc::clone(&self.order),
      })
    }
  }

  impl AsyncWork for KeyedWaitWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      if id == 0 {
        self.gate.wait().await;
      } else {
        lock(&self.order).push(id);
      }
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let clock = fairlane::ManualClock::new();
  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());
  let order = Arc::new(Mutex::new(Vec::<u64>::new()));
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let depths = fairlane::PerLane::from_fn(|_| nz(4));
  let resolved = keyed::Options::new(team_opts(1, Limit::Unlimited, Limit::Unlimited), depths)
    .with_pass_limit(Priority::Interactive, None)
    .with_pass_limit(Priority::Batch, None)
    .with_max_wait(Priority::Interactive, None)
    .with_max_wait(Priority::Batch, None)
    .resolve(&crate::Machine::with_cores(nz(1)))
    .expect("options resolve");

  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    resolved,
    Partitioner::new(),
    Parts::new(
      KeyedWaitBuild {
        gate,
        order: Arc::clone(&order),
      },
      below.edge(),
      EventLog::new(),
    )
    .with_clock(clock.clone()),
  )
  .await
  .expect("keyed tasks launch succeeds")
  .into_parts();
  settle().await;

  let (t0, s0) = Ticket::new(0, &log);
  producer
    .reserve(&Address::new(0_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 0")
    .send(Item::new(0), t0)
    .expect("send 0");
  settle().await;

  let mut stubs = Vec::new();
  for (lane, id) in [
    (Priority::Interactive, 1_u64),
    (Priority::Interactive, 2),
    (Priority::Batch, 10),
  ] {
    let (t, s) = Ticket::new(id, &log);
    producer
      .reserve(&Address::new(id).ending(), lane)
      .await
      .expect("reserve")
      .send(Item::new(id), t)
      .expect("send");
    stubs.push((id, s));
  }

  producer
    .live()
    .set_max_wait(Priority::Batch, Some(Duration::from_secs(5)));
  clock.advance(Duration::from_secs(6));
  gate_guard.open();
  settle().await;

  assert_eq!(s0.outcome(), Some(Ok(0)));
  for (id, s) in stubs {
    assert_eq!(s.outcome(), Some(Ok(id)));
  }
  assert_eq!(
    lock(&order)[0],
    10,
    "task keyed live set_max_wait must promote Batch stream"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn live_set_restart_limit_retires_member_at_new_limit() {
  let stepper = Stepper::install(112);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build = FnBuild::new(|_| {
    Ok(FnWork::<(u64, u64)>::new(|_turn| {
      Err(Fault::Fatal("single fatal loss"))
    }))
  });
  let resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_restart_limit(5),
    1,
    1,
    8,
  );
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer.live().set_restart_limit(1);
  advance_secs(1).await;

  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(1).await;

  assert!(
    observer
      .retired()
      .iter()
      .any(|r| r.member() == member(0, 0) && *r.cause() == RetirementCause::RestartLimit),
    "live restart_limit=1 must retire on first loss: {:?}",
    observer.retired()
  );
  assert!(
    !observer.built().iter().any(|b| b.member() == member(0, 1)),
    "gen 1 must never build after live restart_limit=1"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_live_set_restart_limit_retires_member_at_new_limit() {
  struct FatalTaskBuild;
  struct FatalTaskWork;

  impl AsyncBuild for FatalTaskBuild {
    type State = FatalTaskWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(FatalTaskWork)
    }
  }

  impl AsyncWork for FatalTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      _turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      Err(Fault::Fatal("single task fatal loss"))
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_restart_limit(5),
    1,
    1,
    8,
  );
  let parts = Parts::new(FatalTaskBuild, below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer.live().set_restart_limit(1);
  advance_secs(1).await;

  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(1).await;

  assert!(
    observer
      .retired()
      .iter()
      .any(|r| r.member() == member(0, 0) && *r.cause() == RetirementCause::RestartLimit),
    "task live restart_limit=1 must retire on first loss: {:?}",
    observer.retired()
  );
  assert!(!observer.built().iter().any(|b| b.member() == member(0, 1)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn live_set_backoff_delays_second_rebuild() {
  let stepper = Stepper::install(113);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build = FnBuild::new(|who: Member| {
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      if who.generation().get() < 2 {
        return Err(Fault::Fatal("fail first two gens"));
      }
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });
  let resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited)
      .with_restart_limit(5)
      .with_backoff(Duration::from_secs(1))
      .with_max_backoff(Duration::from_secs(60)),
    1,
    1,
    8,
  );
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer.live().set_backoff(Duration::from_secs(10));
  advance_secs(1).await;

  // Loss 1 on gen 0 -> immediate gen 1; loss 2 on gen 1 -> waits live backoff of 10s before gen 2.
  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let _s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;

  advance_secs(5).await;
  assert!(
    !observer.built().iter().any(|b| b.member() == member(0, 2)),
    "gen 2 must still be in 10s live backoff at 5s"
  );
  assert_eq!(team.snapshot().members()[0].state(), MemberState::Backoff);

  advance_secs(7).await;
  assert!(
    observer.built().iter().any(|b| b.member() == member(0, 2)),
    "gen 2 must build once 10s live backoff expires"
  );
  let s3 = send_item(&producer, Priority::Batch, 3, &log).await;
  settle().await;
  assert_eq!(s3.outcome(), Some(Ok(3)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_live_set_backoff_delays_second_rebuild() {
  struct BackoffTaskBuild;
  struct BackoffTaskWork(Member);

  impl AsyncBuild for BackoffTaskBuild {
    type State = BackoffTaskWork;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(BackoffTaskWork(who))
    }
  }

  impl AsyncWork for BackoffTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      if self.0.generation().get() < 2 {
        return Err(Fault::Fatal("fail first two task gens"));
      }
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited)
      .with_restart_limit(5)
      .with_backoff(Duration::from_secs(1))
      .with_max_backoff(Duration::from_secs(60)),
    1,
    1,
    8,
  );
  let parts = Parts::new(BackoffTaskBuild, below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer.live().set_backoff(Duration::from_secs(10));
  advance_secs(1).await;

  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let _s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;

  advance_secs(5).await;
  assert!(!observer.built().iter().any(|b| b.member() == member(0, 2)));
  assert_eq!(team.snapshot().members()[0].state(), MemberState::Backoff);

  advance_secs(7).await;
  assert!(observer.built().iter().any(|b| b.member() == member(0, 2)));
  let s3 = send_item(&producer, Priority::Batch, 3, &log).await;
  settle().await;
  assert_eq!(s3.outcome(), Some(Ok(3)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn live_set_max_backoff_caps_exponential_rebuild_delay() {
  let stepper = Stepper::install(114);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build = FnBuild::new(|who: Member| {
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      if who.generation().get() < 3 {
        return Err(Fault::Fatal("fail first three gens"));
      }
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });
  let resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited)
      .with_restart_limit(5)
      .with_backoff(Duration::from_secs(5))
      .with_max_backoff(Duration::from_secs(60)),
    1,
    1,
    8,
  );
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer.live().set_max_backoff(Duration::from_secs(6));
  advance_secs(1).await;

  // Loss 1 (gen 0): 0s -> gen 1; Loss 2 (gen 1): 5s -> gen 2; Loss 3 (gen 2): min(10s, 6s) = 6s.
  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let _s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  advance_secs(6).await;
  assert!(observer.built().iter().any(|b| b.member() == member(0, 2)));

  let _s3 = send_item(&producer, Priority::Batch, 3, &log).await;
  settle().await;
  // At 7s (< 10s uncapped, > 6s capped), gen 3 must already be built.
  advance_secs(7).await;
  assert!(
    observer.built().iter().any(|b| b.member() == member(0, 3)),
    "live max_backoff=6s must cap third-loss delay below 10s"
  );

  let s4 = send_item(&producer, Priority::Batch, 4, &log).await;
  settle().await;
  assert_eq!(s4.outcome(), Some(Ok(4)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_live_set_max_backoff_caps_exponential_rebuild_delay() {
  struct MaxBackoffTaskBuild;
  struct MaxBackoffTaskWork(Member);

  impl AsyncBuild for MaxBackoffTaskBuild {
    type State = MaxBackoffTaskWork;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(MaxBackoffTaskWork(who))
    }
  }

  impl AsyncWork for MaxBackoffTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      if self.0.generation().get() < 3 {
        return Err(Fault::Fatal("fail first three task gens"));
      }
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited)
      .with_restart_limit(5)
      .with_backoff(Duration::from_secs(5))
      .with_max_backoff(Duration::from_secs(60)),
    1,
    1,
    8,
  );
  let parts = Parts::new(MaxBackoffTaskBuild, below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer.live().set_max_backoff(Duration::from_secs(6));
  advance_secs(1).await;

  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  let _s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  advance_secs(6).await;
  assert!(observer.built().iter().any(|b| b.member() == member(0, 2)));

  let _s3 = send_item(&producer, Priority::Batch, 3, &log).await;
  settle().await;
  advance_secs(7).await;
  assert!(
    observer.built().iter().any(|b| b.member() == member(0, 3)),
    "task live max_backoff=6s must cap third-loss delay below 10s"
  );

  let s4 = send_item(&producer, Priority::Batch, 4, &log).await;
  settle().await;
  assert_eq!(s4.outcome(), Some(Ok(4)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn live_set_stall_notice_reports_slow_member() {
  let stepper = Stepper::install(115);
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      gate.wait();
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });
  let resolved = resolve_opts(
    team_opts(1, Limit::After(Duration::from_secs(20)), Limit::Unlimited).with_stall_notice(None),
    1,
    1,
    8,
  );
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer
    .live()
    .set_stall_notice(Some(Duration::from_secs(2)));
  advance_secs(1).await;

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(4).await;
  assert!(
    observer
      .events()
      .iter()
      .any(|e| matches!(e, Event::Slow(s) if s.member() == member(0, 0))),
    "live set_stall_notice must emit Event::Slow: {:?}",
    observer.events()
  );

  gate_guard.open();
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_live_set_stall_notice_reports_slow_member() {
  struct SlowTaskBuild(AsyncGate);
  struct SlowTaskWork(AsyncGate);

  impl AsyncBuild for SlowTaskBuild {
    type State = SlowTaskWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(SlowTaskWork(self.0.clone()))
    }
  }

  impl AsyncWork for SlowTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      self.0.wait().await;
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(
    team_opts(1, Limit::After(Duration::from_secs(20)), Limit::Unlimited).with_stall_notice(None),
    1,
    1,
    8,
  );
  let parts = Parts::new(SlowTaskBuild(gate), below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer
    .live()
    .set_stall_notice(Some(Duration::from_secs(2)));
  advance_secs(1).await;

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(4).await;
  assert!(
    observer
      .events()
      .iter()
      .any(|e| matches!(e, Event::Slow(s) if s.member() == member(0, 0))),
    "task live set_stall_notice must emit Event::Slow: {:?}",
    observer.events()
  );

  gate_guard.open();
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn keyed_live_set_stall_notice_reports_slow_member() {
  let stepper = Stepper::install(116);
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      gate.wait();
      let id = turn.items()[0].id;
      let _ = turn.answer(0, id);
      Ok(())
    }))
  });
  let opts = resolve_keyed_opts(
    team_opts(1, Limit::After(Duration::from_secs(20)), Limit::Unlimited).with_stall_notice(None),
    4,
    None,
  );
  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();
  settle().await;

  producer
    .live()
    .set_stall_notice(Some(Duration::from_secs(2)));
  advance_secs(1).await;

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve")
    .send(Item::new(1), t1)
    .expect("send");
  settle().await;
  advance_secs(4).await;
  assert!(
    observer
      .events()
      .iter()
      .any(|e| matches!(e, Event::Slow(s) if s.member() == member(0, 0))),
    "keyed live set_stall_notice must emit Event::Slow: {:?}",
    observer.events()
  );

  gate_guard.open();
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_live_set_stall_notice_reports_slow_member() {
  struct KeyedSlowBuild(AsyncGate);
  struct KeyedSlowWork(AsyncGate);

  impl AsyncBuild for KeyedSlowBuild {
    type State = KeyedSlowWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(KeyedSlowWork(self.0.clone()))
    }
  }

  impl AsyncWork for KeyedSlowWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      self.0.wait().await;
      let id = turn.items()[0].id;
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let opts = resolve_keyed_opts(
    team_opts(1, Limit::After(Duration::from_secs(20)), Limit::Unlimited).with_stall_notice(None),
    4,
    None,
  );
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
    TokioRuntime,
    opts,
    Partitioner::new(),
    Parts::new(KeyedSlowBuild(gate), below.edge(), observer.clone()),
  )
  .await
  .expect("keyed tasks launch succeeds")
  .into_parts();
  settle().await;

  producer
    .live()
    .set_stall_notice(Some(Duration::from_secs(2)));
  advance_secs(1).await;

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve")
    .send(Item::new(1), t1)
    .expect("send");
  settle().await;
  advance_secs(4).await;
  assert!(
    observer
      .events()
      .iter()
      .any(|e| matches!(e, Event::Slow(s) if s.member() == member(0, 0))),
    "task keyed live set_stall_notice must emit Event::Slow: {:?}",
    observer.events()
  );

  gate_guard.open();
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn live_clear_stall_timeout_restores_lower_tier() {
  let stepper = Stepper::install(117);
  let gate = stepper.gate();
  let mut gate_guard = OpenOnDrop::new(gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build = FnBuild::new(move |_| {
    let gate = gate.clone();
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      gate.wait();
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let live = producer.live();
  live.set_stall_timeout(Limit::After(Duration::from_secs(3)));
  advance_secs(1).await;
  assert_eq!(
    team.snapshot().stall_timeout().value(),
    Limit::After(Duration::from_secs(3))
  );
  assert_eq!(team.snapshot().stall_timeout().tier(), Tier::Live);

  live.clear_stall_timeout();
  advance_secs(1).await;
  assert_eq!(team.snapshot().stall_timeout().value(), Limit::Unlimited);
  assert_eq!(team.snapshot().stall_timeout().tier(), Tier::Default);

  // Hold past the old 3s live timeout: with the lower Unlimited tier restored, nothing fences.
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(8).await;
  assert!(observer.out_of_service().is_empty());
  assert!(observer.losses().is_empty());

  gate_guard.open();
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_live_clear_stall_timeout_restores_lower_tier() {
  struct ClearStallBuild(AsyncGate);
  struct ClearStallWork(AsyncGate);

  impl AsyncBuild for ClearStallBuild {
    type State = ClearStallWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(ClearStallWork(self.0.clone()))
    }
  }

  impl AsyncWork for ClearStallWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      self.0.wait().await;
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  let gate = AsyncGate::new();
  let mut gate_guard = OpenAsyncOnDrop::new(gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(ClearStallBuild(gate), below.edge(), observer.clone());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let live = producer.live();
  live.set_stall_timeout(Limit::After(Duration::from_secs(3)));
  advance_secs(1).await;
  assert_eq!(
    team.snapshot().stall_timeout().value(),
    Limit::After(Duration::from_secs(3))
  );
  assert_eq!(team.snapshot().stall_timeout().tier(), Tier::Live);

  live.clear_stall_timeout();
  advance_secs(1).await;
  assert_eq!(team.snapshot().stall_timeout().value(), Limit::Unlimited);
  assert_eq!(team.snapshot().stall_timeout().tier(), Tier::Default);

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(8).await;
  assert!(observer.losses().is_empty());

  gate_guard.open();
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn live_set_build_timeout_times_out_stalled_rebuild() {
  let stepper = Stepper::install(118);
  let rebuild_gate = stepper.gate();
  let mut rebuild_guard = OpenOnDrop::new(rebuild_gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build = FnBuild::new(move |who: Member| {
    if who == member(0, 1) {
      rebuild_gate.wait();
    }
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 1 && who == member(0, 0) {
          return Err(Fault::Fatal("trigger rebuild"));
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });
  let resolved = resolve_opts(
    team_opts(2, Limit::Unlimited, Limit::Unlimited).with_backoff(Duration::from_secs(1)),
    1,
    1,
    8,
  );
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer
    .live()
    .set_build_timeout(Limit::After(Duration::from_secs(3)));
  advance_secs(1).await;

  stepper.hold(member(1, 0));
  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(5).await;

  assert!(
    observer
      .losses()
      .iter()
      .any(|r| r.loss().member() == member(0, 1) && r.loss().kind() == LossKind::BuildTimedOut),
    "live set_build_timeout must time out stalled gen 1 build: {:?}",
    observer.losses()
  );

  rebuild_guard.open();
  stepper.let_run(member(1, 0));
  advance_secs(4).await;
  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_live_set_build_timeout_times_out_stalled_rebuild() {
  struct LiveBuildTimeoutBuild(AsyncGate);
  struct LiveBuildTimeoutWork(Member);

  impl AsyncBuild for LiveBuildTimeoutBuild {
    type State = LiveBuildTimeoutWork;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      if who == member(0, 1) {
        self.0.wait().await;
      }
      Ok(LiveBuildTimeoutWork(who))
    }
  }

  impl AsyncWork for LiveBuildTimeoutWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 1 && self.0 == member(0, 0) {
          return Err(Fault::Fatal("trigger task rebuild"));
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  let rebuild_gate = AsyncGate::new();
  let mut rebuild_guard = OpenAsyncOnDrop::new(rebuild_gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_backoff(Duration::from_secs(1)),
    1,
    1,
    8,
  );
  let parts = Parts::new(
    LiveBuildTimeoutBuild(rebuild_gate),
    below.edge(),
    observer.clone(),
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  producer
    .live()
    .set_build_timeout(Limit::After(Duration::from_secs(3)));
  advance_secs(1).await;

  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(5).await;

  assert!(
    observer
      .losses()
      .iter()
      .any(|r| r.loss().member() == member(0, 1) && r.loss().kind() == LossKind::BuildTimedOut),
    "task live set_build_timeout must time out stalled gen 1 build: {:?}",
    observer.losses()
  );

  rebuild_guard.open();
  advance_secs(4).await;
  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn live_clear_build_timeout_restores_lower_tier() {
  let stepper = Stepper::install(119);
  let rebuild_gate = stepper.gate();
  let mut rebuild_guard = OpenOnDrop::new(rebuild_gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let build = FnBuild::new(move |who: Member| {
    if who == member(0, 1) {
      rebuild_gate.wait();
    }
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 1 && who == member(0, 0) {
          return Err(Fault::Fatal("trigger rebuild"));
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let live = producer.live();
  live.set_build_timeout(Limit::After(Duration::from_secs(3)));
  advance_secs(1).await;
  assert_eq!(
    team.snapshot().build_timeout().value(),
    Limit::After(Duration::from_secs(3))
  );
  assert_eq!(team.snapshot().build_timeout().tier(), Tier::Live);

  live.clear_build_timeout();
  advance_secs(1).await;
  assert_eq!(team.snapshot().build_timeout().value(), Limit::Unlimited);
  assert_eq!(team.snapshot().build_timeout().tier(), Tier::Default);

  // Hold gen 1 build past the cleared 3s timeout: it must not time out.
  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(6).await;
  assert!(
    !observer
      .losses()
      .iter()
      .any(|r| r.loss().kind() == LossKind::BuildTimedOut)
  );
  assert!(observer.out_of_service().is_empty());

  rebuild_guard.open();
  settle().await;
  assert!(observer.built().iter().any(|b| b.member() == member(0, 1)));
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  assert_eq!(s2.outcome(), Some(Ok(2)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_live_clear_build_timeout_restores_lower_tier() {
  struct ClearBuildTimeoutBuild(AsyncGate);
  struct ClearBuildTimeoutWork(Member);

  impl AsyncBuild for ClearBuildTimeoutBuild {
    type State = ClearBuildTimeoutWork;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      if who == member(0, 1) {
        self.0.wait().await;
      }
      Ok(ClearBuildTimeoutWork(who))
    }
  }

  impl AsyncWork for ClearBuildTimeoutWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 1 && self.0 == member(0, 0) {
          return Err(Fault::Fatal("trigger task rebuild"));
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  let rebuild_gate = AsyncGate::new();
  let mut rebuild_guard = OpenAsyncOnDrop::new(rebuild_gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();
  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 1, 1, 8);
  let parts = Parts::new(
    ClearBuildTimeoutBuild(rebuild_gate),
    below.edge(),
    observer.clone(),
  );
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let live = producer.live();
  live.set_build_timeout(Limit::After(Duration::from_secs(3)));
  advance_secs(1).await;
  assert_eq!(
    team.snapshot().build_timeout().value(),
    Limit::After(Duration::from_secs(3))
  );
  assert_eq!(team.snapshot().build_timeout().tier(), Tier::Live);

  live.clear_build_timeout();
  advance_secs(1).await;
  assert_eq!(team.snapshot().build_timeout().value(), Limit::Unlimited);
  assert_eq!(team.snapshot().build_timeout().tier(), Tier::Default);

  let _s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  advance_secs(6).await;
  assert!(
    !observer
      .losses()
      .iter()
      .any(|r| r.loss().kind() == LossKind::BuildTimedOut)
  );

  rebuild_guard.open();
  settle().await;
  assert!(observer.built().iter().any(|b| b.member() == member(0, 1)));
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  settle().await;
  assert_eq!(s2.outcome(), Some(Ok(2)));

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn keyed_reassigned_event_reaches_observer() {
  struct PinToZero;
  impl Placer<u64> for PinToZero {
    fn place(&self, _key: &u64, members: &Members<'_>) -> Option<MemberIndex> {
      members.iter().next()
    }
  }

  // Movable: losing member 0 hands off resting stream 20 and reports handed_off == 1.
  {
    let stepper = Stepper::install(120);
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let build = FnBuild::new(|who: Member| {
      Ok(FnWork::<(u64, u64)>::new(move |turn| {
        let id = turn.items()[0].id;
        if id == 3 && who == member(0, 0) {
          return Err(Fault::Fatal("lose owner"));
        }
        let _ = turn.answer(0, id);
        Ok(())
      }))
    });
    let opts = resolve_keyed_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 4, None);
    let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, _>(
      TokioRuntime,
      opts,
      Partitioner::new().with_placer(PinToZero),
      Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper),
    )
    .await
    .expect("keyed launch succeeds")
    .into_parts();
    settle().await;

    for (key, id) in [(10_u64, 1_u64), (20, 2)] {
      let (t, s) = Ticket::new(id, &log);
      producer
        .reserve(&Address::new(key), Priority::Batch)
        .await
        .expect("reserve")
        .send(Item::new(id), t)
        .expect("send");
      settle().await;
      assert_eq!(s.outcome(), Some(Ok(id)));
    }
    let (t3, _s3) = Ticket::new(3, &log);
    producer
      .reserve(&Address::new(10_u64).ending(), Priority::Batch)
      .await
      .expect("reserve 3")
      .send(Item::new(3), t3)
      .expect("send 3");
    settle().await;
    advance_secs(1).await;

    assert!(
      observer.events().iter().any(|e| {
        matches!(
          e,
          Event::Reassigned(r)
            if r.member() == member(0, 0) && r.handed_off() == 1 && r.displaced() == 0
        )
      }),
      "movable reclaim must deliver Event::Reassigned(handed_off=1): {:?}",
      observer.events()
    );
    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }

  // Pinned: losing member 0 displaces resting stream 20 and reports displaced == 1.
  {
    let stepper = Stepper::install(121);
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let build = FnBuild::new(|who: Member| {
      Ok(FnWork::<(u64, u64)>::new(move |turn| {
        let id = turn.items()[0].id;
        if id == 3 && who == member(0, 0) {
          return Err(Fault::Fatal("lose pinned owner"));
        }
        let _ = turn.answer(0, id);
        Ok(())
      }))
    });
    let opts = resolve_keyed_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 4, None);
    let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Pinned, _>(
      TokioRuntime,
      opts,
      Partitioner::new().pinned().with_placer(PinToZero),
      Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper),
    )
    .await
    .expect("keyed pinned launch succeeds")
    .into_parts();
    settle().await;

    for (key, id) in [(10_u64, 1_u64), (20, 2)] {
      let (t, s) = Ticket::new(id, &log);
      producer
        .reserve(&Address::new(key), Priority::Batch)
        .await
        .expect("reserve")
        .send(Item::new(id), t)
        .expect("send");
      settle().await;
      assert_eq!(s.outcome(), Some(Ok(id)));
    }
    let (t3, _s3) = Ticket::new(3, &log);
    producer
      .reserve(&Address::new(10_u64).ending(), Priority::Batch)
      .await
      .expect("reserve 3")
      .send(Item::new(3), t3)
      .expect("send 3");
    settle().await;
    advance_secs(1).await;

    assert!(
      observer.events().iter().any(|e| {
        matches!(
          e,
          Event::Reassigned(r)
            if r.member() == member(0, 0) && r.handed_off() == 0 && r.displaced() == 1
        )
      }),
      "pinned reclaim must deliver Event::Reassigned(displaced=1): {:?}",
      observer.events()
    );
    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_reassigned_event_reaches_observer() {
  struct PinToZero;
  impl Placer<u64> for PinToZero {
    fn place(&self, _key: &u64, members: &Members<'_>) -> Option<MemberIndex> {
      members.iter().next()
    }
  }

  struct LoseItem3Build;
  struct LoseItem3Work(Member);

  impl AsyncBuild for LoseItem3Build {
    type State = LoseItem3Work;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(LoseItem3Work(who))
    }
  }

  impl AsyncWork for LoseItem3Work {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      if id == 3 && self.0 == member(0, 0) {
        return Err(Fault::Fatal("lose task owner"));
      }
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  // Movable task reclaim -> Event::Reassigned(handed_off=1).
  {
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let opts = resolve_keyed_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 4, None);
    let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, _>(
      TokioRuntime,
      opts,
      Partitioner::new().with_placer(PinToZero),
      Parts::new(LoseItem3Build, below.edge(), observer.clone()),
    )
    .await
    .expect("keyed tasks launch succeeds")
    .into_parts();
    settle().await;

    for (key, id) in [(10_u64, 1_u64), (20, 2)] {
      let (t, s) = Ticket::new(id, &log);
      producer
        .reserve(&Address::new(key), Priority::Batch)
        .await
        .expect("reserve")
        .send(Item::new(id), t)
        .expect("send");
      settle().await;
      assert_eq!(s.outcome(), Some(Ok(id)));
    }
    let (t3, _s3) = Ticket::new(3, &log);
    producer
      .reserve(&Address::new(10_u64).ending(), Priority::Batch)
      .await
      .expect("reserve 3")
      .send(Item::new(3), t3)
      .expect("send 3");
    settle().await;
    advance_secs(1).await;

    assert!(
      observer.events().iter().any(|e| {
        matches!(
          e,
          Event::Reassigned(r)
            if r.member() == member(0, 0) && r.handed_off() == 1 && r.displaced() == 0
        )
      }),
      "task movable reclaim must deliver Event::Reassigned(handed_off=1): {:?}",
      observer.events()
    );
    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }

  // Pinned task reclaim -> Event::Reassigned(displaced=1).
  {
    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let opts = resolve_keyed_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 4, None);
    let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Pinned, _>(
      TokioRuntime,
      opts,
      Partitioner::new().pinned().with_placer(PinToZero),
      Parts::new(LoseItem3Build, below.edge(), observer.clone()),
    )
    .await
    .expect("keyed pinned tasks launch succeeds")
    .into_parts();
    settle().await;

    for (key, id) in [(10_u64, 1_u64), (20, 2)] {
      let (t, s) = Ticket::new(id, &log);
      producer
        .reserve(&Address::new(key), Priority::Batch)
        .await
        .expect("reserve")
        .send(Item::new(id), t)
        .expect("send");
      settle().await;
      assert_eq!(s.outcome(), Some(Ok(id)));
    }
    let (t3, _s3) = Ticket::new(3, &log);
    producer
      .reserve(&Address::new(10_u64).ending(), Priority::Batch)
      .await
      .expect("reserve 3")
      .send(Item::new(3), t3)
      .expect("send 3");
    settle().await;
    advance_secs(1).await;

    assert!(
      observer.events().iter().any(|e| {
        matches!(
          e,
          Event::Reassigned(r)
            if r.member() == member(0, 0) && r.handed_off() == 0 && r.displaced() == 1
        )
      }),
      "task pinned reclaim must deliver Event::Reassigned(displaced=1): {:?}",
      observer.events()
    );
    drop(producer);
    let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
    assert_eq!(report.detached(), 0);
  }
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn keyed_placer_reads_open_streams_and_places_streams() {
  type SeenCounts = Arc<Mutex<Vec<(u64, Vec<(MemberIndex, Option<usize>)>)>>>;

  struct FewestPlacer {
    seen: SeenCounts,
  }

  impl Placer<u64> for FewestPlacer {
    fn place(&self, key: &u64, members: &Members<'_>) -> Option<MemberIndex> {
      assert_eq!(members.open_streams(MemberIndex::new(99)), None);
      let readings: Vec<_> = members
        .iter()
        .map(|m| (m, members.open_streams(m)))
        .collect();
      lock(&self.seen).push((*key, readings.clone()));
      readings
        .into_iter()
        .filter_map(|(m, count)| Some((count?, m)))
        .min()
        .map(|(_, m)| m)
    }
  }

  let stepper = Stepper::install(122);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let worked_by = Arc::new(Mutex::new(Vec::<(u64, MemberIndex)>::new()));

  let worked_b = Arc::clone(&worked_by);
  let build = FnBuild::new(move |who: Member| {
    let worked = Arc::clone(&worked_b);
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let id = turn.items()[0].id;
      lock(&worked).push((id, who.index()));
      let _ = turn.answer(0, id);
      Ok(())
    }))
  });
  let opts = resolve_keyed_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 4, None);
  let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, _>(
    TokioRuntime,
    opts,
    Partitioner::new().with_placer(FewestPlacer {
      seen: Arc::clone(&seen),
    }),
    Parts::new(build, below.edge(), EventLog::new()).with_stepper(&stepper),
  )
  .await
  .expect("keyed launch succeeds")
  .into_parts();
  settle().await;

  let m0 = MemberIndex::new(0);
  let m1 = MemberIndex::new(1);

  // Key 1 opens with both members at 0 -> placed on m0.
  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));

  // Key 2 opens while m0 holds 1 stream and m1 holds 0 -> placed on m1.
  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(2_u64), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2), t2)
    .expect("send 2");
  settle().await;
  assert_eq!(s2.outcome(), Some(Ok(2)));

  // Close key 1 on m0; then key 3 opens while m0 holds 0 and m1 holds 1 -> placed on m0.
  let (t1b, s1b) = Ticket::new(11, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 1b")
    .send(Item::new(11), t1b)
    .expect("send 1b");
  settle().await;
  assert_eq!(s1b.outcome(), Some(Ok(11)));

  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(3_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 3")
    .send(Item::new(3), t3)
    .expect("send 3");
  settle().await;
  assert_eq!(s3.outcome(), Some(Ok(3)));

  let observations = lock(&seen).clone();
  assert_eq!(observations[0], (1, vec![(m0, Some(0)), (m1, Some(0))]));
  assert_eq!(observations[1], (2, vec![(m0, Some(1)), (m1, Some(0))]));
  assert_eq!(
    observations.last().cloned(),
    Some((3, vec![(m0, Some(0)), (m1, Some(1))]))
  );
  assert_eq!(*lock(&worked_by), vec![(1, m0), (2, m1), (11, m0), (3, m0)]);

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_keyed_placer_reads_open_streams_and_places_streams() {
  type SeenCounts = Arc<Mutex<Vec<(u64, Vec<(MemberIndex, Option<usize>)>)>>>;

  struct FewestPlacer {
    seen: SeenCounts,
  }

  impl Placer<u64> for FewestPlacer {
    fn place(&self, key: &u64, members: &Members<'_>) -> Option<MemberIndex> {
      assert_eq!(members.open_streams(MemberIndex::new(99)), None);
      let readings: Vec<_> = members
        .iter()
        .map(|m| (m, members.open_streams(m)))
        .collect();
      lock(&self.seen).push((*key, readings.clone()));
      readings
        .into_iter()
        .filter_map(|(m, count)| Some((count?, m)))
        .min()
        .map(|(_, m)| m)
    }
  }

  struct RecordMemberBuild(Arc<Mutex<Vec<(u64, MemberIndex)>>>);
  struct RecordMemberWork {
    who: MemberIndex,
    worked: Arc<Mutex<Vec<(u64, MemberIndex)>>>,
  }

  impl AsyncBuild for RecordMemberBuild {
    type State = RecordMemberWork;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(RecordMemberWork {
        who: who.index(),
        worked: Arc::clone(&self.0),
      })
    }
  }

  impl AsyncWork for RecordMemberWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let id = turn.items()[0].id;
      lock(&self.worked).push((id, self.who));
      let _ = turn.answer(0, id);
      Ok(())
    }
  }

  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let worked_by = Arc::new(Mutex::new(Vec::new()));
  let opts = resolve_keyed_opts(team_opts(2, Limit::Unlimited, Limit::Unlimited), 4, None);
  let (team, producer) = keyed::tasks::<_, _, Ticket, _, _, _, u64, u64, Movable, _>(
    TokioRuntime,
    opts,
    Partitioner::new().with_placer(FewestPlacer {
      seen: Arc::clone(&seen),
    }),
    Parts::new(
      RecordMemberBuild(Arc::clone(&worked_by)),
      below.edge(),
      EventLog::new(),
    ),
  )
  .await
  .expect("keyed tasks launch succeeds")
  .into_parts();
  settle().await;

  let m0 = MemberIndex::new(0);
  let m1 = MemberIndex::new(1);

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(&Address::new(1_u64), Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1), t1)
    .expect("send 1");
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));

  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(&Address::new(2_u64), Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2), t2)
    .expect("send 2");
  settle().await;
  assert_eq!(s2.outcome(), Some(Ok(2)));

  let (t1b, s1b) = Ticket::new(11, &log);
  producer
    .reserve(&Address::new(1_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 1b")
    .send(Item::new(11), t1b)
    .expect("send 1b");
  settle().await;
  assert_eq!(s1b.outcome(), Some(Ok(11)));

  let (t3, s3) = Ticket::new(3, &log);
  producer
    .reserve(&Address::new(3_u64).ending(), Priority::Batch)
    .await
    .expect("reserve 3")
    .send(Item::new(3), t3)
    .expect("send 3");
  settle().await;
  assert_eq!(s3.outcome(), Some(Ok(3)));

  let observations = lock(&seen).clone();
  assert_eq!(observations[0], (1, vec![(m0, Some(0)), (m1, Some(0))]));
  assert_eq!(observations[1], (2, vec![(m0, Some(1)), (m1, Some(0))]));
  assert_eq!(
    observations.last().cloned(),
    Some((3, vec![(m0, Some(0)), (m1, Some(1))]))
  );
  assert_eq!(*lock(&worked_by), vec![(1, m0), (2, m1), (11, m0), (3, m0)]);

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn quarantine_zero_remembers_nothing_and_skips_fingerprint() {
  static FP_CALLS: AtomicUsize = AtomicUsize::new(0);

  struct CountFpWork;
  impl Work for CountFpWork {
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
        if item.id == 1 {
          panic!("blame item 1");
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }

    fn fingerprint(item: &Self::Item) -> Option<crate::Fingerprint> {
      FP_CALLS.fetch_add(1, Ordering::SeqCst);
      crate::fixtures::fingerprint(item)
    }
  }

  struct CountFpBuild;
  impl Build for CountFpBuild {
    type State = CountFpWork;
    type Error = &'static str;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CountFpWork)
    }
  }

  FP_CALLS.store(0, Ordering::SeqCst);
  let stepper = Stepper::install(123);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_quarantine(0),
    1,
    1,
    8,
  );
  let parts = Parts::new(CountFpBuild, below.edge(), EventLog::new()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1).with_fingerprint(7), t1)
    .expect("send 1");
  settle().await;
  advance_secs(1).await;
  assert!(matches!(s1.outcome(), Some(Err(Unanswered::Blamed(_)))));
  assert_eq!(team.snapshot().quarantined(), 0);

  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2).with_fingerprint(7), t2)
    .expect("quarantine 0 must refuse no item");
  settle().await;
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(
    FP_CALLS.load(Ordering::SeqCst),
    0,
    "quarantine 0 must never ask body for a fingerprint"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn task_quarantine_zero_remembers_nothing_and_skips_fingerprint() {
  static TASK_FP_CALLS: AtomicUsize = AtomicUsize::new(0);

  struct CountFpTaskWork;
  impl AsyncWork for CountFpTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        if item.id == 1 {
          panic!("blame task item 1");
        }
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }

    fn fingerprint(item: &Self::Item) -> Option<crate::Fingerprint> {
      TASK_FP_CALLS.fetch_add(1, Ordering::SeqCst);
      crate::fixtures::fingerprint(item)
    }
  }

  struct CountFpTaskBuild;
  impl AsyncBuild for CountFpTaskBuild {
    type State = CountFpTaskWork;
    type Error = &'static str;

    async fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(CountFpTaskWork)
    }
  }

  TASK_FP_CALLS.store(0, Ordering::SeqCst);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let resolved = resolve_opts(
    team_opts(1, Limit::Unlimited, Limit::Unlimited).with_quarantine(0),
    1,
    1,
    8,
  );
  let parts = Parts::new(CountFpTaskBuild, below.edge(), EventLog::new());
  let (team, producer) = pooled::tasks(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let (t1, s1) = Ticket::new(1, &log);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 1")
    .send(Item::new(1).with_fingerprint(7), t1)
    .expect("send 1");
  settle().await;
  advance_secs(1).await;
  assert!(matches!(s1.outcome(), Some(Err(Unanswered::Blamed(_)))));
  assert_eq!(team.snapshot().quarantined(), 0);

  let (t2, s2) = Ticket::new(2, &log);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 2")
    .send(Item::new(2).with_fingerprint(7), t2)
    .expect("quarantine 0 must refuse no item");
  settle().await;
  assert_eq!(s2.outcome(), Some(Ok(2)));
  assert_eq!(
    TASK_FP_CALLS.load(Ordering::SeqCst),
    0,
    "task quarantine 0 must never ask body for a fingerprint"
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn member_thread_uses_configured_stack_size() {
  #[inline(never)]
  fn recurse_stack(depth: usize) -> u8 {
    let mut frame = [u8::try_from(depth & 0xFF).unwrap_or(0); 4096];
    let byte = core::hint::black_box(&mut frame)[0];
    if depth == 0 {
      byte
    } else {
      byte.wrapping_add(recurse_stack(depth - 1))
    }
  }

  let stepper = Stepper::install(124);
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let build = FnBuild::new(|_| {
    Ok(FnWork::<(u64, u64)>::new(|turn| {
      // 1024 * 4 KiB = 4 MiB on stack: overflows Rust's 2 MiB default stack, fits cleanly in 16 MiB.
      let checksum = u64::from(recurse_stack(1024));
      let _ = turn.answer(0, checksum);
      Ok(())
    }))
  });
  let team = team_opts(1, Limit::Unlimited, Limit::Unlimited)
    .with_stack_size(core::num::NonZeroUsize::new(16 * 1024 * 1024));
  let resolved = resolve_opts(team, 1, 1, 8);
  let parts = Parts::new(build, below.edge(), EventLog::new()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  settle().await;
  assert!(
    matches!(s1.outcome(), Some(Ok(_))),
    "member thread with 16 MiB stack must complete 4 MiB recursion: {:?}",
    s1.outcome()
  );

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn snapshot_reports_nonzero_member_and_team_telemetry() {
  let stepper = Stepper::install(125);
  let work_gate = stepper.gate();
  let mut work_guard = OpenOnDrop::new(work_gate.clone());
  let rebuild_gate = stepper.gate();
  let mut rebuild_guard = OpenOnDrop::new(rebuild_gate.clone());
  let log = Log::default();
  let below = Below::<(u64, u64)>::new(8, &log);
  let observer = EventLog::new();

  let build = FnBuild::new(move |who: Member| {
    if who == member(0, 1) {
      rebuild_gate.wait();
    }
    let work_gate = work_gate.clone();
    Ok(FnWork::<(u64, u64)>::new(move |turn| {
      let first = turn.items()[0].id;
      if first == 1 {
        work_gate.wait();
      } else if first == 10 && who == member(0, 0) {
        return Err(Fault::Fatal("create suspects"));
      } else if first == 10 && who == member(0, 1) {
        panic!("blame suspect for quarantine");
      }
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }))
  });

  let resolved = resolve_opts(team_opts(1, Limit::Unlimited, Limit::Unlimited), 2, 2, 8);
  let parts = Parts::new(build, below.edge(), observer.clone()).with_stepper(&stepper);
  let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
    .await
    .expect("launch succeeds")
    .into_parts();
  settle().await;

  // 1. Hold member 0 while parked so sending items 1 & 2 leaves it woken outside a poll.
  stepper.hold(member(0, 0));
  let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
  let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
  advance_secs(2).await;
  let woken_snap = team.snapshot();
  assert!(
    woken_snap.members()[0]
      .woken_for()
      .is_some_and(|d| d >= Duration::from_secs(1)),
    "woken_for must be non-zero while held woken: {:?}",
    woken_snap.members()[0]
  );

  // 2. Release member 0 so it takes batch [1, 2] and blocks inside work_gate (in_poll == true).
  stepper.let_run(member(0, 0));
  settle().await;
  advance_secs(2).await;
  let working_snap = team.snapshot();
  let m0 = &working_snap.members()[0];
  assert_eq!(m0.activity(), Activity::Working);
  assert_eq!(m0.in_hand(), 2);
  assert!(
    m0.since() >= Duration::from_secs(1),
    "since: {:?}",
    m0.since()
  );
  assert!(
    m0.turn_for() >= Duration::from_secs(1),
    "turn_for: {:?}",
    m0.turn_for()
  );
  assert!(m0.busy_share() > 0.0, "busy_share: {}", m0.busy_share());
  assert!(
    m0.in_poll_for()
      .is_some_and(|d| d >= Duration::from_secs(1)),
    "in_poll_for: {:?}",
    m0.in_poll_for()
  );

  work_guard.open();
  settle().await;
  assert_eq!(s1.outcome(), Some(Ok(1)));
  assert_eq!(s2.outcome(), Some(Ok(2)));

  // 3. Queue a 2-item batch [10, 11] while member 0 is held, then let gen 0 declare Fatal while
  //    gen 1 stalls in rebuild_gate: both items sit in Band::Suspect and loss telemetry updates.
  stepper.hold(member(0, 0));
  let (t10, s10) = Ticket::new(10, &log);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 10")
    .send(Item::new(10).with_fingerprint(9), t10)
    .expect("send 10");
  let (t11, s11) = Ticket::new(11, &log);
  producer
    .reserve(Priority::Batch)
    .await
    .expect("reserve 11")
    .send(Item::new(11), t11)
    .expect("send 11");
  stepper.let_run(member(0, 0));
  settle().await;
  advance_secs(1).await;

  let loss_snap = team.snapshot();
  assert_eq!(
    loss_snap.suspects(),
    2,
    "both items of lost batch must be suspects"
  );
  let m0 = &loss_snap.members()[0];
  assert_eq!(m0.losses(), 1);
  assert_eq!(m0.consecutive_losses(), 1);
  assert_eq!(m0.last_loss().map(|l| l.kind()), Some(LossKind::Declared));

  // 4. Open rebuild_gate: gen 1 takes suspect 10 alone and panics, quarantining fingerprint 9.
  rebuild_guard.open();
  settle().await;
  advance_secs(2).await;
  assert!(matches!(s10.outcome(), Some(Err(Unanswered::Blamed(_)))));
  assert_eq!(s11.outcome(), Some(Ok(11)));
  assert_eq!(team.snapshot().quarantined(), 1);

  drop(producer);
  let report = shutdown_after(team, Shutdown::Graceful(Deadline::unlimited()), 2).await;
  assert_eq!(report.detached(), 0);
}

// Two-worker runtime with a 50ms real sample period lets the supervisor sample while member 0
// blocks inside `Future::poll` for `in_poll_for` (impossible on a single-threaded paused runtime).
#[test]
#[cfg_attr(miri, ignore)]
fn task_snapshot_reports_nonzero_member_and_team_telemetry() {
  use agnostic_lite::{AsyncSpawner, LocalRuntimeLite, RuntimeLite, Yielder};

  static SPAWN_SEQ: AtomicUsize = AtomicUsize::new(0);
  static HOLD_MEMBER: AtomicBool = AtomicBool::new(false);
  static HELD_WAKER: Mutex<Option<Waker>> = Mutex::new(None);

  #[derive(Debug, Clone, Copy, Default)]
  struct HoldableSpawner;

  impl Yielder for HoldableSpawner {
    async fn yield_now() {
      tokio::task::yield_now().await;
    }

    async fn yield_now_local() {
      tokio::task::yield_now().await;
    }
  }

  impl AsyncSpawner for HoldableSpawner {
    type JoinHandle<O>
      = <<TokioRuntime as RuntimeLite>::Spawner as AsyncSpawner>::JoinHandle<O>
    where
      O: Send + 'static;

    fn spawn<F>(future: F) -> Self::JoinHandle<F::Output>
    where
      F::Output: Send + 'static,
      F: Future + Send + 'static,
    {
      // Spawn 0 = supervisor driver, spawn 1 = member 0 gen 0, spawn 2 = flusher.
      let seq = SPAWN_SEQ.fetch_add(1, Ordering::SeqCst);
      if seq == 1 {
        <<TokioRuntime as RuntimeLite>::Spawner as AsyncSpawner>::spawn(async move {
          let mut inner = Box::pin(future);
          poll_fn(|cx| {
            if HOLD_MEMBER.load(Ordering::SeqCst) {
              *lock(&HELD_WAKER) = Some(cx.waker().clone());
              Poll::Pending
            } else {
              inner.as_mut().poll(cx)
            }
          })
          .await
        })
      } else {
        <<TokioRuntime as RuntimeLite>::Spawner as AsyncSpawner>::spawn(future)
      }
    }
  }

  #[derive(Debug, Clone, Copy, Default)]
  struct HoldableRuntime;

  impl LocalRuntimeLite for HoldableRuntime {
    type LocalSpawner = <TokioRuntime as LocalRuntimeLite>::LocalSpawner;
    type BlockingSpawner = <TokioRuntime as LocalRuntimeLite>::BlockingSpawner;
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
      "holdable-tokio"
    }
    fn fqname() -> &'static str {
      "holdable-tokio"
    }
    fn block_on<F: Future>(f: F) -> F::Output {
      <TokioRuntime as LocalRuntimeLite>::block_on(f)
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
    fn delay_local<F: Future>(duration: Duration, fut: F) -> Self::LocalDelay<F> {
      <TokioRuntime as LocalRuntimeLite>::delay_local(duration, fut)
    }
    fn delay_local_at<F: Future>(deadline: Self::Instant, fut: F) -> Self::LocalDelay<F> {
      <TokioRuntime as LocalRuntimeLite>::delay_local_at(deadline, fut)
    }
    fn timeout_local<F: Future>(duration: Duration, future: F) -> Self::LocalTimeout<F> {
      <TokioRuntime as LocalRuntimeLite>::timeout_local(duration, future)
    }
    fn timeout_local_at<F: Future>(deadline: Self::Instant, future: F) -> Self::LocalTimeout<F> {
      <TokioRuntime as LocalRuntimeLite>::timeout_local_at(deadline, future)
    }
  }

  impl RuntimeLite for HoldableRuntime {
    type Spawner = HoldableSpawner;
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
    fn delay<F: Future + Send>(duration: Duration, fut: F) -> Self::Delay<F> {
      <TokioRuntime as RuntimeLite>::delay(duration, fut)
    }
    fn delay_at<F: Future + Send>(deadline: Self::Instant, fut: F) -> Self::Delay<F> {
      <TokioRuntime as RuntimeLite>::delay_at(deadline, fut)
    }
    fn timeout<F: Future + Send>(duration: Duration, fut: F) -> Self::Timeout<F> {
      <TokioRuntime as RuntimeLite>::timeout(duration, fut)
    }
    fn timeout_at<F: Future + Send>(deadline: Self::Instant, future: F) -> Self::Timeout<F> {
      <TokioRuntime as RuntimeLite>::timeout_at(deadline, future)
    }
  }

  struct TelemetryTaskBuild {
    poll_gate: SyncGate,
    in_poll_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
    rebuild_gate: AsyncGate,
    rebuilding_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
  }

  struct TelemetryTaskWork {
    who: Member,
    poll_gate: SyncGate,
    in_poll_tx: Arc<Mutex<Option<std::sync::mpsc::Sender<()>>>>,
  }

  impl AsyncBuild for TelemetryTaskBuild {
    type State = TelemetryTaskWork;
    type Error = &'static str;

    async fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      if who == member(0, 1) {
        if let Some(tx) = lock(&self.rebuilding_tx).take() {
          let _ = tx.send(());
        }
        self.rebuild_gate.wait().await;
      }
      Ok(TelemetryTaskWork {
        who,
        poll_gate: self.poll_gate.clone(),
        in_poll_tx: Arc::clone(&self.in_poll_tx),
      })
    }
  }

  impl AsyncWork for TelemetryTaskWork {
    type Item = Item;
    type Output = (u64, u64);
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    async fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut AsyncTurn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      let first = turn.items()[0].id;
      if first == 1 {
        let gate = self.poll_gate.clone();
        let tx = Arc::clone(&self.in_poll_tx);
        poll_fn(|_| {
          if let Some(tx) = lock(&tx).take() {
            let _ = tx.send(());
          }
          gate.wait();
          Poll::Ready(())
        })
        .await;
      } else if first == 10 && self.who == member(0, 0) {
        return Err(Fault::Fatal("create task suspects"));
      } else if first == 10 && self.who == member(0, 1) {
        panic!("blame task suspect");
      }
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }

    fn fingerprint(item: &Self::Item) -> Option<crate::Fingerprint> {
      crate::fixtures::fingerprint(item)
    }
  }

  SPAWN_SEQ.store(0, Ordering::SeqCst);
  HOLD_MEMBER.store(false, Ordering::SeqCst);
  *lock(&HELD_WAKER) = None;

  let rt = tokio::runtime::Builder::new_multi_thread()
    .worker_threads(2)
    .enable_time()
    .build()
    .expect("build 2-worker runtime");

  rt.block_on(async {
    let poll_gate = SyncGate::new();
    let mut poll_guard = OpenSyncOnDrop::new(poll_gate.clone());
    let (in_poll_tx, in_poll_rx) = std::sync::mpsc::channel();
    let rebuild_gate = AsyncGate::new();
    let mut rebuild_guard = OpenAsyncOnDrop::new(rebuild_gate.clone());
    let (rebuilding_tx, rebuilding_rx) = std::sync::mpsc::channel();

    let log = Log::default();
    let below = Below::<(u64, u64)>::new(8, &log);
    let observer = EventLog::new();
    let resolved = resolve_opts(
      team_opts(1, Limit::Unlimited, Limit::Unlimited)
        .with_sample_period(Duration::from_millis(50)),
      2,
      2,
      8,
    );
    let parts = Parts::new(
      TelemetryTaskBuild {
        poll_gate,
        in_poll_tx: Arc::new(Mutex::new(Some(in_poll_tx))),
        rebuild_gate,
        rebuilding_tx: Arc::new(Mutex::new(Some(rebuilding_tx))),
      },
      below.edge(),
      observer.clone(),
    );
    let (team, producer) = pooled::tasks(HoldableRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();

    wait_until_async(
      || team.snapshot().members()[0].activity() == Activity::Idle,
      "member 0 parked idle",
    )
    .await;

    // 1. Hold member 0 outside poll, queue items [1, 2], wait for non-zero woken_for.
    HOLD_MEMBER.store(true, Ordering::SeqCst);
    let s1 = send_item(&producer, Priority::Batch, 1, &log).await;
    let s2 = send_item(&producer, Priority::Batch, 2, &log).await;
    wait_until_async(
      || {
        team.snapshot().members()[0]
          .woken_for()
          .is_some_and(|d| d > Duration::ZERO)
      },
      "non-zero woken_for sampled",
    )
    .await;

    // 2. Release member 0: it takes [1, 2] and holds poll_gate inside Future::poll (in_poll=true).
    HOLD_MEMBER.store(false, Ordering::SeqCst);
    if let Some(w) = lock(&HELD_WAKER).take() {
      w.wake();
    }
    in_poll_rx
      .recv_timeout(HANG_GUARD)
      .expect("member 0 entered in-poll gate");
    wait_until_async(
      || {
        let snap = team.snapshot();
        let m0 = &snap.members()[0];
        m0.activity() == Activity::Working
          && m0.in_hand() == 2
          && m0.since() > Duration::ZERO
          && m0.turn_for() > Duration::ZERO
          && m0.busy_share() > 0.0
          && m0.in_poll_for().is_some_and(|d| d > Duration::ZERO)
      },
      "all working and in_poll telemetry fields non-zero",
    )
    .await;

    poll_guard.open();
    wait_until_async(
      || s1.outcome().is_some() && s2.outcome().is_some(),
      "items 1 and 2 answered",
    )
    .await;

    // 3. Hold member 0 while queuing batch [10, 11], then release so gen 0 declares Fatal while
    //    gen 1 stalls in rebuild_gate -> suspects == 2 and loss fields non-zero.
    HOLD_MEMBER.store(true, Ordering::SeqCst);
    let (t10, s10) = Ticket::new(10, &log);
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve 10")
      .send(Item::new(10).with_fingerprint(9), t10)
      .expect("send 10");
    let (t11, s11) = Ticket::new(11, &log);
    producer
      .reserve(Priority::Batch)
      .await
      .expect("reserve 11")
      .send(Item::new(11), t11)
      .expect("send 11");
    HOLD_MEMBER.store(false, Ordering::SeqCst);
    if let Some(w) = lock(&HELD_WAKER).take() {
      w.wake();
    }
    rebuilding_rx
      .recv_timeout(HANG_GUARD)
      .expect("gen 1 entered rebuild_gate");
    wait_until_async(
      || team.snapshot().members()[0].losses() == 1,
      "loss published to snapshot",
    )
    .await;

    let loss_snap = team.snapshot();
    assert_eq!(loss_snap.suspects(), 2);
    let m0 = &loss_snap.members()[0];
    assert_eq!(m0.losses(), 1);
    assert_eq!(m0.consecutive_losses(), 1);
    assert_eq!(m0.last_loss().map(|l| l.kind()), Some(LossKind::Declared));

    // 4. Open rebuild_gate: gen 1 takes suspect 10 alone and panics -> quarantined == 1.
    rebuild_guard.open();
    wait_until_async(
      || s10.outcome().is_some() && s11.outcome().is_some(),
      "suspects 10 and 11 settled",
    )
    .await;
    assert!(matches!(s10.outcome(), Some(Err(Unanswered::Blamed(_)))));
    assert_eq!(s11.outcome(), Some(Ok(11)));
    assert_eq!(team.snapshot().quarantined(), 1);

    drop(producer);
    let report = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
    assert_eq!(report.detached(), 0);
  });
}
