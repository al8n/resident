//! The two driver execution modes: resident OS threads and runtime tasks.

use core::{fmt, marker::PhantomData, panic::AssertUnwindSafe, task::Waker};
use std::panic::catch_unwind;

use agnostic_lite::RuntimeLite;
use futures_channel::mpsc::UnboundedSender;

use super::{
  letting::{SpawnError, Spawned},
  reach::Reach,
};
use crate::{
  AsyncBuild, Build, Claim, Downstream, Fingerprint, Member, Observer, TeamOptions,
  body::{OnTask, OnThread},
  cell::LateMarks,
  claim::LateLends,
  fact::Fact,
  intake::Intake,
  member::{
    ExitGuard, LaunchSlot, Shares, TaskArgs, ThreadArgs, member_loop, task_loop, thread_name,
  },
  park::MemberWaker,
  quarantine::Quarantine,
  record::Record,
  requests::ServiceCell,
  supervisor::MemberKind,
  sync::Arc,
  ways::Ways,
};

/// How [`Driver`] builds and starts one generation of a member, whose work comes from the team's
/// ways `W`: OS threads ([`ThreadMode`]) or runtime tasks ([`TaskMode`]).
// On the trait: clippy 1.101 reads no `allow` on `spawn` itself where its parameter behind a `cfg`
// is in the build.
#[allow(
  clippy::too_many_arguments,
  reason = "`spawn` is one handoff, which bundles the generation's shares"
)]
pub(crate) trait DriverMode<W: Ways> {
  type Build: Send + Sync + 'static;
  type Output;
  type Error: fmt::Display + Send + 'static;

  fn kind() -> MemberKind;

  fn fingerprint(item: &W::Item) -> Option<Fingerprint>;

  /// Starts one generation of `member`, returning its [`Reach`] and, for tasks, its join handle.
  fn spawn<R, D>(
    member: Member,
    options: &TeamOptions,
    way: &W,
    services: Arc<ServiceCell>,
    quarantine: Arc<Quarantine>,
    flusher: Waker,
    late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
    lends: Arc<LateLends<W::Claim>>,
    record: Arc<Record>,
    facts: UnboundedSender<Fact>,
    observer: std::sync::Arc<dyn Observer>,
    build: std::sync::Arc<Self::Build>,
    launch_error: Option<Arc<LaunchSlot<Self::Error>>>,
    #[cfg(all(feature = "test-util", not(loom)))] stepper: Option<
      &std::sync::Arc<crate::stepper::Core>,
    >,
  ) -> Spawned<W, D, R>
  where
    R: RuntimeLite,
    D: Downstream<<W::Claim as Claim>::Origin, Self::Output>;
}

/// [`DriverMode`] for a team of resident OS threads.
pub(crate) struct ThreadMode<B, C>(PhantomData<fn() -> (B, C)>);

impl<B, C, W> DriverMode<W> for ThreadMode<B, C>
where
  B: Build,
  C: OnThread<
      Body = B::State,
      Item = W::Item,
      Answer = <W::Claim as Claim>::Answer,
      Fault = <W::Claim as Claim>::Fault,
      Stream = <W::Intake as Intake>::Stream,
      Made = <W::Intake as Intake>::Made,
    >,
  <W::Claim as Claim>::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
  W: Ways,
{
  type Build = B;
  type Output = C::Output;
  type Error = B::Error;

  fn kind() -> MemberKind {
    MemberKind::Thread
  }

  fn fingerprint(item: &W::Item) -> Option<Fingerprint> {
    C::fingerprint(item)
  }

  fn spawn<R, D>(
    member: Member,
    options: &TeamOptions,
    way: &W,
    services: Arc<ServiceCell>,
    quarantine: Arc<Quarantine>,
    flusher: Waker,
    late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
    lends: Arc<LateLends<W::Claim>>,
    record: Arc<Record>,
    facts: UnboundedSender<Fact>,
    observer: std::sync::Arc<dyn Observer>,
    build: std::sync::Arc<Self::Build>,
    launch_error: Option<Arc<LaunchSlot<Self::Error>>>,
    #[cfg(all(feature = "test-util", not(loom)))] stepper: Option<
      &std::sync::Arc<crate::stepper::Core>,
    >,
  ) -> Spawned<W, D, R>
  where
    R: RuntimeLite,
    D: Downstream<<W::Claim as Claim>::Origin, Self::Output>,
  {
    #[cfg(all(feature = "test-util", not(loom)))]
    let member_waker = if let Some(stepper) = stepper {
      stepper.enroll(member);
      let stepping: std::sync::Arc<dyn crate::park::Stepping> =
        std::sync::Arc::clone(stepper) as std::sync::Arc<dyn crate::park::Stepping>;
      MemberWaker::stepped(stepping, member)
    } else {
      MemberWaker::thread()
    };
    #[cfg(not(all(feature = "test-util", not(loom))))]
    let member_waker = MemberWaker::thread();

    let name = match thread_name(options.label().as_str(), member.index()) {
      Ok(name) => name,
      Err(error) => {
        member_waker.ended();
        return Err(SpawnError::Io(error));
      }
    };

    let reach = Reach::new(
      member,
      std::sync::Arc::clone(&member_waker),
      Arc::new(way.cells()),
    );
    let end_facts = facts.clone();
    let shares = Shares {
      claims: Arc::clone(reach.claims()),
      downstream: Arc::clone(reach.downstream()),
      request: Arc::clone(reach.request()),
      services,
      quarantine,
      suspects: way.suspects(),
      flusher,
      late,
      lends,
      record,
      fingerprint: <Self as DriverMode<W>>::fingerprint,
    };
    let args = ThreadArgs::<B, W::Intake, D> {
      member,
      label: options.label().clone(),
      words: Arc::clone(reach.words()),
      member_waker: std::sync::Arc::clone(&member_waker),
      seed: way.seed(reach.cells(), member),
      shares,
      facts,
      end_facts,
      observer,
      build,
      launch_error,
    };

    let mut builder = std::thread::Builder::new().name(name);
    if let Some(stack_size) = options.stack_size() {
      builder = builder.stack_size(stack_size.get());
    }
    match builder.spawn(move || member_loop::<B, C, _, _>(args)) {
      Ok(_handle) => {
        #[cfg(all(feature = "test-util", not(loom)))]
        if let Some(stepper) = stepper {
          stepper.activate(member);
        }
        Ok((reach, None))
      }
      Err(error) => {
        member_waker.ended();
        Err(SpawnError::Io(error))
      }
    }
  }
}

/// [`DriverMode`] for a team of runtime tasks.
pub(crate) struct TaskMode<B, C>(PhantomData<fn() -> (B, C)>);

impl<B, C, W> DriverMode<W> for TaskMode<B, C>
where
  B: AsyncBuild,
  C: OnTask<
      Body = B::State,
      Item = W::Item,
      Answer = <W::Claim as Claim>::Answer,
      Fault = <W::Claim as Claim>::Fault,
      Stream = <W::Intake as Intake>::Stream,
      Made = <W::Intake as Intake>::Made,
    >,
  <W::Claim as Claim>::Fault: fmt::Display + Send + Sync,
  B::Error: fmt::Display + Send + 'static,
  W: Ways,
  W::Item: Sync,
  W::Intake: Send,
  <W::Intake as Intake>::Stream: Send,
{
  type Build = B;
  type Output = C::Output;
  type Error = B::Error;

  fn kind() -> MemberKind {
    MemberKind::Task
  }

  fn fingerprint(item: &W::Item) -> Option<Fingerprint> {
    C::fingerprint(item)
  }

  fn spawn<R, D>(
    member: Member,
    options: &TeamOptions,
    way: &W,
    services: Arc<ServiceCell>,
    quarantine: Arc<Quarantine>,
    flusher: Waker,
    late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
    lends: Arc<LateLends<W::Claim>>,
    record: Arc<Record>,
    facts: UnboundedSender<Fact>,
    observer: std::sync::Arc<dyn Observer>,
    build: std::sync::Arc<Self::Build>,
    launch_error: Option<Arc<LaunchSlot<Self::Error>>>,
    #[cfg(all(feature = "test-util", not(loom)))] stepper: Option<
      &std::sync::Arc<crate::stepper::Core>,
    >,
  ) -> Spawned<W, D, R>
  where
    R: RuntimeLite,
    D: Downstream<<W::Claim as Claim>::Origin, Self::Output>,
  {
    #[cfg(all(feature = "test-util", not(loom)))]
    let _ = stepper;

    let member_waker = MemberWaker::task();
    let reach = Reach::new(
      member,
      std::sync::Arc::clone(&member_waker),
      Arc::new(way.cells()),
    );
    let exit_guard = ExitGuard::new(
      facts.clone(),
      member,
      MemberKind::Task,
      Arc::clone(reach.words()),
    );
    let shares = Shares {
      claims: Arc::clone(reach.claims()),
      downstream: Arc::clone(reach.downstream()),
      request: Arc::clone(reach.request()),
      services,
      quarantine,
      suspects: way.suspects(),
      flusher,
      late,
      lends,
      record,
      fingerprint: <Self as DriverMode<W>>::fingerprint,
    };
    let args = TaskArgs::<B, W::Intake, D> {
      member,
      label: options.label().clone(),
      words: Arc::clone(reach.words()),
      member_waker,
      seed: way.seed(reach.cells(), member),
      shares,
      facts,
      exit_guard,
      observer,
      build,
      launch_error,
    };
    let future = task_loop::<R, B, C, W::Intake, D>(args);
    // The closure submits the member's task to the runtime alone; a panic drops `future` cleanly
    // with an unfenced `ExitGuard` that sends no end fact.
    match catch_unwind(AssertUnwindSafe(move || R::spawn(future))) {
      Ok(handle) => Ok((reach, Some(handle))),
      Err(payload) => {
        let reason = crate::catch::message(&*payload);
        Err(SpawnError::Panicked {
          error: std::io::Error::other(reason.as_str()),
          payload,
        })
      }
    }
  }
}
