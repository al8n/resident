//! The OS thread runner and the runtime task runner driving a member's stepped loop.

use core::{
  any::Any,
  fmt,
  future::{Future, poll_fn},
  marker::PhantomData,
  mem,
  panic::AssertUnwindSafe,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::panic::{catch_unwind, resume_unwind};

use agnostic_lite::RuntimeLite;
use futures_channel::mpsc::UnboundedSender;
use packvec::Utf8Bytes;

use super::{
  asking::{Ask, BuildEnd, CallEnd, End, FinishEnd, Outbox},
  doors::MemberDoors,
  exit::ExitGuard,
  hands::{Ended, Hands, Shares},
  steps::Loop,
  way::Stepped,
};
use crate::{
  AlreadySettled, AsyncBuild, Build, BuildFailure, CallbackKind, CallbackPanic, Claim, Downstream,
  EmitError, Event, Member, MemberIndex, Observer, Unbuilt,
  body::{Around, OnTask, OnThread},
  catch::{Caught, discard, dispose, let_go, message},
  driver::Words,
  event::tell,
  fact::Fact,
  heartbeat::Heartbeat,
  held::Held,
  intake::Intake,
  park::{MemberWaker, Pinned, attended, park, rest},
  requests::RequestDrive,
  supervisor::MemberKind,
  sync::{Arc, Mutex, lock},
  tail::TailDoors,
  work::{Doors, Emit},
};

/// What a build failure's text reads where the error's own `Display` panicked.
const BUILD_ERROR_UNWRITTEN: &str = "a build's error panicked while being written";

/// Builds the OS thread name `<label>/<index>` for a member, rejecting a label that contains a
/// NUL byte before `std::thread::Builder::spawn` could panic on it.
pub(crate) fn thread_name(label: &str, index: MemberIndex) -> Result<String, std::io::Error> {
  if label.as_bytes().contains(&0) {
    return Err(std::io::Error::new(
      std::io::ErrorKind::InvalidInput,
      "a team's label must not contain a NUL byte",
    ));
  }
  Ok(format!("{label}/{index}"))
}

/// One member's typed first-build failure slot, shared between the launch and generation 0.
pub(crate) struct LaunchSlot<E> {
  inner: Mutex<LaunchSlotState<E>>,
}

struct LaunchSlotState<E> {
  closed: bool,
  failure: Held<BuildFailure<E>>,
}

impl<E> LaunchSlot<E> {
  /// An open slot holding no failure yet.
  pub(crate) fn new() -> Arc<Self> {
    Arc::new(Self {
      inner: Mutex::new(LaunchSlotState {
        closed: false,
        failure: Held::empty(),
      }),
    })
  }

  /// Stores `failure` if the launch has not closed this slot; otherwise hands `failure` back so
  /// the caller drops it outside the lock under a catch.
  pub(crate) fn put(&self, failure: BuildFailure<E>) -> Option<BuildFailure<E>> {
    let mut state = lock(&self.inner);
    if state.closed {
      Some(failure)
    } else {
      state.failure.replace(failure)
    }
  }

  /// Closes the slot and takes whatever failure was stored there, if any.
  pub(crate) fn close_and_take(&self) -> Option<BuildFailure<E>> {
    let mut state = lock(&self.inner);
    state.closed = true;
    state.failure.take()
  }
}

/// Everything the supervisor's driver hands a member's OS thread at spawn.
///
/// The thread constructs its [`Intake`], [`Hands`] and [`Loop`] itself from these shares so
/// `pooled::threads` requires no `Send` or `Sync` bound on the body's `Fault`, and no `Send` bound
/// on `B::State`.
pub(crate) struct ThreadArgs<B: Build, N: Intake, D> {
  pub(crate) member: Member,
  pub(crate) label: Utf8Bytes,
  pub(crate) words: Arc<Words>,
  pub(crate) member_waker: std::sync::Arc<MemberWaker>,
  pub(crate) seed: N::Seed,
  pub(crate) shares: Shares<N::Item, N::Claim, D>,
  pub(crate) facts: UnboundedSender<Fact>,
  pub(crate) end_facts: UnboundedSender<Fact>,
  pub(crate) observer: std::sync::Arc<dyn Observer>,
  pub(crate) build: std::sync::Arc<B>,
  pub(crate) launch_error: Option<Arc<LaunchSlot<B::Error>>>,
}

/// Notifies the stepper seam that this generation's thread has exited, after [`ExitGuard`] has
/// queued its end fact.
struct EndStepper(std::sync::Arc<MemberWaker>);

impl Drop for EndStepper {
  fn drop(&mut self) {
    self.0.ended();
  }
}

/// Wraps [`MemberDoors`] to forward and dispose caught panic payloads immediately after each door
/// call so long-running or repeatedly yielding calls never retain unbounded panic payloads.
struct ObservedDoors<'a, 't, G: Claim, D> {
  doors: &'a mut MemberDoors<'t, G, D>,
  observer: &'a Held<std::sync::Arc<dyn Observer>>,
}

impl<'a, 't, G: Claim, D> ObservedDoors<'a, 't, G, D> {
  fn new(
    doors: &'a mut MemberDoors<'t, G, D>,
    observer: &'a Held<std::sync::Arc<dyn Observer>>,
  ) -> Self {
    Self { doors, observer }
  }

  fn flush_caught(&mut self) {
    if !self.doors.caught.get_mut().is_empty() {
      for caught in self.doors.caught() {
        tell_caught(self.observer, caught);
      }
    }
  }

  fn flush_caught_shared(&self) {
    let caught = {
      let mut slot = self.doors.caught.borrow_mut();
      if slot.is_empty() {
        Vec::new()
      } else {
        mem::take(&mut *slot)
      }
    };
    for item in caught {
      tell_caught(self.observer, item);
    }
  }
}

impl<G: Claim, D: Downstream<G::Origin, O>, O> Doors<O, G::Answer> for ObservedDoors<'_, '_, G, D> {
  fn is_answered(&self, at: usize) -> bool {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::is_answered(self.doors, at)
  }

  fn is_given_up(&self, at: usize) -> bool {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::is_given_up(self.doors, at)
  }

  fn is_withdrawn(&self, at: usize) -> bool {
    let result =
      catch_once(|| <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::is_withdrawn(self.doors, at));
    self.flush_caught_shared();
    match result {
      Ok(answer) => answer,
      Err(panic) => resume_unwind(panic),
    }
  }

  fn is_stopping(&self) -> bool {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::is_stopping(self.doors)
  }

  fn door_dropped(&self) {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::door_dropped(self.doors);
    self.flush_caught_shared();
  }

  fn request_dropped(&self) {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::request_dropped(self.doors);
    self.flush_caught_shared();
  }

  fn give_up_stream(&mut self) {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::give_up_stream(self.doors);
  }

  fn answer(&mut self, at: usize, answer: G::Answer) -> Result<(), AlreadySettled<G::Answer>> {
    let result =
      catch_once(|| <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::answer(self.doors, at, answer));
    self.flush_caught();
    match result {
      Ok(reply) => reply,
      Err(panic) => resume_unwind(panic),
    }
  }

  fn emit_step(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>> {
    let result = catch_once(|| {
      <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::emit_step(self.doors, cx, emit)
    });
    self.flush_caught();
    match result {
      Ok(step) => step,
      Err(panic) => resume_unwind(panic),
    }
  }

  fn request_step(&mut self, cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()> {
    let result = catch_once(|| {
      <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::request_step(self.doors, cx, request)
    });
    self.flush_caught();
    match result {
      Ok(step) => step,
      Err(panic) => resume_unwind(panic),
    }
  }
}

impl<G: Claim, D: Downstream<G::Origin, O>, O> TailDoors<O> for ObservedDoors<'_, '_, G, D> {
  fn is_stopping(&self) -> bool {
    <Self as Doors<O, G::Answer>>::is_stopping(self)
  }

  fn door_dropped(&self) {
    <Self as Doors<O, G::Answer>>::door_dropped(self);
  }

  fn emit_step(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>> {
    <Self as Doors<O, G::Answer>>::emit_step(self, cx, emit)
  }
}

/// Tells `observer` about one caught panic of a caller's callback.
pub(crate) fn tell_caught(observer: &Held<std::sync::Arc<dyn Observer>>, caught: Caught) {
  let call = caught.call;
  let panicked = CallbackPanic::caught(call, caught.into_payload());
  if let Some(observer) = observer.get() {
    tell(&**observer, &Event::CallbackPanicked(panicked));
  }
}

/// Lets `value` go under a catch, telling `observer` as [`CallbackKind::Drop`] if its destructor
/// panics.
fn let_go_telling<T>(value: T, observer: &Held<std::sync::Arc<dyn Observer>>) {
  let mut caught = Vec::new();
  let_go(value, CallbackKind::Drop, &mut caught);
  for item in caught {
    tell_caught(observer, item);
  }
}

/// Drains `outbox`: sends non-end facts through `facts` under a catch FIRST, since each wakes the
/// supervisor; then tells caught panics, each of whose payloads is dropped here, and defects to
/// `observer`.
pub(super) fn flush_outbox(
  outbox: &mut Outbox,
  facts: &Held<UnboundedSender<Fact>>,
  observer: &Held<std::sync::Arc<dyn Observer>>,
) {
  for fact in outbox.facts.drain(..) {
    if let Some(sender) = facts.get() {
      // The closure sends the crate's own fact alone; only the runtime's wake may unwind.
      if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
        let _ = sender.unbounded_send(fact);
      })) {
        outbox
          .caught
          .push(Caught::new(CallbackKind::Waker, payload));
      }
    }
  }
  for caught in outbox.caught.drain(..) {
    tell_caught(observer, caught);
  }
  for defect in outbox.defects.drain(..) {
    if let Some(observer) = observer.get() {
      tell(&**observer, &Event::Defect(defect));
    }
  }
}

/// Applies the result of one build attempt, storing `body` in `state` or any launch failure in
/// `launch_error`, formatting errors under a catch, and returning the [`BuildEnd`] to feed to
/// [`Loop::built`].
fn finish_build_outcome<S, E: fmt::Display>(
  outcome: Result<Result<S, Unbuilt<E>>, Box<dyn Any + Send>>,
  state: &mut Held<S>,
  launch_error: &mut Option<Arc<LaunchSlot<E>>>,
  observer: &Held<std::sync::Arc<dyn Observer>>,
) -> BuildEnd {
  match outcome {
    Ok(Ok(body)) => {
      *launch_error = None;
      if let Some(previous) = state.replace(body) {
        let_go_telling(previous, observer);
      }
      BuildEnd::Built
    }
    Ok(Err(unbuilt)) => {
      let (is_never, error) = match unbuilt {
        Unbuilt::Later(error) => (false, error),
        Unbuilt::Never(error) => (true, error),
      };
      // The closure formats the build error alone and mutates nothing of the crate's.
      let text = match catch_unwind(AssertUnwindSafe(|| error.to_string())) {
        Ok(text) => Utf8Bytes::from(text),
        Err(payload) => {
          tell_caught(observer, Caught::new(CallbackKind::Display, payload));
          Utf8Bytes::from_static(BUILD_ERROR_UNWRITTEN)
        }
      };
      if let Some(slot) = launch_error.take() {
        if let Some(returned) = slot.put(BuildFailure::Refused(error)) {
          let_go_telling(returned, observer);
        }
      } else {
        let_go_telling(error, observer);
      }
      let end = if is_never {
        Unbuilt::Never(text)
      } else {
        Unbuilt::Later(text)
      };
      BuildEnd::Unbuilt(end)
    }
    Err(payload) => {
      let text = message(&*payload);
      if let Some(slot) = launch_error.take()
        && let Some(returned) = slot.put(BuildFailure::Panicked(text.clone()))
      {
        let_go_telling(returned, observer);
      }
      let_go_telling(payload, observer);
      BuildEnd::Panicked(text)
    }
  }
}

#[cfg(all(debug_assertions, not(loom)))]
std::thread_local! {
  static ON_MEMBER_THREAD: core::cell::Cell<bool> = const { core::cell::Cell::new(false) };
}

/// Marks the current thread as a resident member thread for the lifetime of this guard in debug
/// builds.
#[cfg(all(debug_assertions, not(loom)))]
struct MemberThreadGuard(bool);

#[cfg(all(debug_assertions, not(loom)))]
impl MemberThreadGuard {
  fn enter() -> Self {
    let previous = ON_MEMBER_THREAD
      .try_with(|flag| flag.replace(true))
      .unwrap_or(false);
    Self(previous)
  }
}

#[cfg(all(debug_assertions, not(loom)))]
impl Drop for MemberThreadGuard {
  fn drop(&mut self) {
    let _ = ON_MEMBER_THREAD.try_with(|flag| flag.set(self.0));
  }
}

/// Whether the calling thread is currently running a resident member loop (debug builds only).
#[cfg(all(debug_assertions, not(loom)))]
pub(crate) fn on_member_thread() -> bool {
  ON_MEMBER_THREAD
    .try_with(core::cell::Cell::get)
    .unwrap_or(false)
}

/// Runs one generation of a thread member to completion.
///
/// The frame order ensures that `_ended` drops last (after `exit_guard` queues the end fact), and
/// `exit_guard` drops after `state`, `machine`, `build`, `facts`, and `observer`. The outer catch
/// owns none of those values, so an unexpected panic leaves them intact for ordered teardown
/// outside the unwind.
pub(crate) fn member_loop<B, C, N, D>(args: ThreadArgs<B, N, D>)
where
  B: Build,
  C: OnThread<Body = B::State, Item = N::Item, Stream = N::Stream, Made = N::Made>,
  C::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
  N: Intake,
  N::Claim: Claim<Answer = C::Answer, Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  let ThreadArgs {
    member,
    label,
    words,
    member_waker,
    seed,
    shares,
    facts,
    end_facts,
    observer,
    build,
    launch_error,
  } = args;

  #[cfg(all(debug_assertions, not(loom)))]
  let _on_member_thread = MemberThreadGuard::enter();
  let _ended = EndStepper(std::sync::Arc::clone(&member_waker));
  let mut exit_guard = ExitGuard::new(end_facts, member, MemberKind::Thread, Arc::clone(&words));
  let observer = Held::new(observer);
  let facts = Held::new(facts);
  let build = Held::new(build);
  let mut launch_error = launch_error;
  let waker = Waker::from(std::sync::Arc::clone(&member_waker));
  let mut state: Held<B::State> = Held::empty();
  let mut outbox = Outbox::default();
  let mut machine = Loop::<N, D, C::Output>::new(
    member,
    MemberKind::Thread,
    words,
    waker.clone(),
    seed,
    Hands::new(member, label, shares),
  );

  // The closure borrows the frame's values and owns none of them: if a panic reaches this catch,
  // the machine, its hands, its batch, and the body's state remain whole for cleanup below.
  let ran = catch_unwind(AssertUnwindSafe(|| {
    park(&member_waker);
    loop {
      let ask = machine.step(&mut outbox);
      flush_outbox(&mut outbox, &facts, &observer);
      match ask {
        Ask::Go => {}
        Ask::Yield => member_waker.hand_over(),
        Ask::Park => park(&member_waker),
        Ask::Build => {
          if machine.heartbeat().is_fenced() {
            machine.build_fenced();
            continue;
          }
          let built = match build.get() {
            Some(factory) => {
              // The closure calls the caller's build factory alone; no crate state is mutated.
              let outcome = catch_unwind(AssertUnwindSafe(|| factory.build(member)));
              finish_build_outcome(outcome, &mut state, &mut launch_error, &observer)
            }
            None => BuildEnd::Panicked(Utf8Bytes::from_static("build factory missing")),
          };
          machine.built(built);
        }
        Ask::Call => {
          let Some(body) = state.get_mut() else {
            machine.called(CallEnd::Ended(Ended::returned(Ok(()))));
            continue;
          };
          let ended = {
            let Some(mut lending) = machine.lend() else {
              continue;
            };
            // `lending`'s drop returns what its doors caught.
            match lending.call() {
              Some((call, doors)) => {
                let mut observed = ObservedDoors::new(doors, &observer);
                C::call(body, call, &mut observed, &member_waker, &waker)
              }
              None => CallEnd::Ended(Ended::returned(Ok(()))),
            }
          };
          machine.called(ended);
        }
        Ask::Finish => {
          let ended = match (state.get_mut(), machine.lend_tail()) {
            (Some(body), Some(mut lending)) => {
              // `lending`'s drop returns what its doors caught.
              let (stream, doors) = lending.split();
              let mut observed = ObservedDoors::new(doors, &observer);
              C::finish(body, stream, &mut observed, &member_waker, &waker)
            }
            (None, _) => FinishEnd::Returned,
            (Some(_), None) => FinishEnd::Fenced,
          };
          machine.finish_ended(ended);
        }
        Ask::DropState => {
          if let Some(body) = state.take() {
            let_go_telling(body, &observer);
          }
          machine.state_dropped();
        }
        Ask::End(end) => {
          exit_guard.tell(end);
          break;
        }
      }
    }
  }));

  if let Err(payload) = ran {
    machine.let_go(&mut outbox);
    flush_outbox(&mut outbox, &facts, &observer);
    if let Some(body) = state.take() {
      let_go_telling(body, &observer);
    }
    dispose(payload);
    exit_guard.crashed();
  }
}

/// Everything the supervisor's driver hands a member's task at spawn.
///
/// The driver constructs [`ExitGuard`] before spawning and moves it in here so a future dropped
/// unpolled by its runtime still drops its guard after letting go of everything the task owns.
pub(crate) struct TaskArgs<B: AsyncBuild, N: Intake, D> {
  pub(crate) member: Member,
  pub(crate) label: Utf8Bytes,
  pub(crate) words: Arc<Words>,
  pub(crate) member_waker: std::sync::Arc<MemberWaker>,
  pub(crate) seed: N::Seed,
  pub(crate) shares: Shares<N::Item, N::Claim, D>,
  pub(crate) facts: UnboundedSender<Fact>,
  pub(crate) exit_guard: ExitGuard,
  pub(crate) observer: std::sync::Arc<dyn Observer>,
  pub(crate) build: std::sync::Arc<B>,
  pub(crate) launch_error: Option<Arc<LaunchSlot<B::Error>>>,
}

/// Owned state held inside a task member's attended loop.
///
/// Its `Drop` guarantees ordered cleanup on every exit path (normal completion, external abort,
/// unpolled drop, or unexpected panic caught by [`attended`]): the machine lets go of any unlent
/// batch and its hands, caught panics and defects flush to the observer, any built body state is
/// let go under a catch, and `build`, `facts`, and `observer` drop through [`Held`] without
/// unwinding.
struct TaskState<B, C, N, D>
where
  B: AsyncBuild,
  C: OnTask<Body = B::State>,
  C::Fault: fmt::Display,
  N: Intake,
  N::Claim: Claim<Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  member: Member,
  machine: Loop<N, D, C::Output>,
  outbox: Outbox,
  body: Held<B::State>,
  launch_error: Option<Arc<LaunchSlot<B::Error>>>,
  build: Held<std::sync::Arc<B>>,
  facts: Held<UnboundedSender<Fact>>,
  observer: Held<std::sync::Arc<dyn Observer>>,
  _call: PhantomData<fn() -> C>,
}

impl<B, C, N, D> Drop for TaskState<B, C, N, D>
where
  B: AsyncBuild,
  C: OnTask<Body = B::State>,
  C::Fault: fmt::Display,
  N: Intake,
  N::Claim: Claim<Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  fn drop(&mut self) {
    self.machine.let_go(&mut self.outbox);
    flush_outbox(&mut self.outbox, &self.facts, &self.observer);
    if let Some(body) = self.body.take() {
      let_go_telling(body, &self.observer);
    }
    if let Some(slot) = self.launch_error.take() {
      discard(slot);
    }
  }
}

/// Outcome of running [`AsyncBuild::build`] inside [`run_build`].
enum BuildPolled<S, E> {
  Ready(Held<Result<S, Unbuilt<E>>>),
  Panicked(Held<Box<dyn Any + Send>>),
  Fenced,
}

/// Drops a pinned build future under its catch and tells `observer` any destructor panic.
fn release_build_future<F>(
  future: &mut Pinned<'_, F>,
  observer: &Held<std::sync::Arc<dyn Observer>>,
) {
  let mut payloads = Vec::new();
  future.let_go_into(&mut payloads);
  for dropped in payloads {
    if let Some(dropped) = dropped.into_inner() {
      tell_caught(observer, Caught::new(CallbackKind::Drop, dropped));
    }
  }
}

/// Calls and awaits `factory.build(member)` under catches for construction, polling, and future
/// teardown, checking `heartbeat` before construction and before each poll so a fenced generation
/// never starts or repolls its build.
async fn run_build<B: AsyncBuild>(
  factory: &B,
  member: Member,
  heartbeat: &Heartbeat,
  observer: &Held<std::sync::Arc<dyn Observer>>,
) -> BuildPolled<B::State, B::Error> {
  if heartbeat.is_fenced() {
    return BuildPolled::Fenced;
  }
  // The closure calls the caller's build factory alone; no crate state is mutated.
  let future = match catch_unwind(AssertUnwindSafe(|| factory.build(member))) {
    Ok(future) => Held::new(future),
    Err(payload) => return BuildPolled::Panicked(Held::new(payload)),
  };
  let future = pin!(future.into_inner());
  let mut future = Pinned::new(future);
  poll_fn(|cx| {
    if heartbeat.is_fenced() {
      release_build_future(&mut future, observer);
      return Poll::Ready(BuildPolled::Fenced);
    }
    // The closure polls the pinned build future alone: one that unwinds is let go below.
    let polled = catch_unwind(AssertUnwindSafe(|| match future.future() {
      Some(fut) => fut.poll(cx),
      None => Poll::Pending,
    }));
    match polled {
      Ok(Poll::Ready(result)) => {
        // Hold the returned value outside the future's drop so a drop panic never runs beside it.
        let result = Held::new(result);
        release_build_future(&mut future, observer);
        Poll::Ready(BuildPolled::Ready(result))
      }
      Ok(Poll::Pending) => Poll::Pending,
      Err(payload) => {
        let payload = Held::new(payload);
        release_build_future(&mut future, observer);
        Poll::Ready(BuildPolled::Panicked(payload))
      }
    }
  })
  .await
}

/// Runs a single-shot closure under [`catch_unwind`], constraining closure-kind inference to
/// `FnOnce` before wrapping in [`AssertUnwindSafe`].
pub(crate) fn catch_once<R>(f: impl FnOnce() -> R) -> Result<R, Box<dyn Any + Send>> {
  catch_unwind(AssertUnwindSafe(f))
}

/// Steps one task member's loop inside [`attended`], returning how its generation ended.
async fn drive_task<R, B, C, N, D>(mut state: TaskState<B, C, N, D>) -> End
where
  R: RuntimeLite,
  B: AsyncBuild,
  C: OnTask<Body = B::State, Item = N::Item, Stream = N::Stream, Made = N::Made>,
  C::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
  N: Intake + Send,
  N::Item: Sync,
  N::Stream: Send,
  N::Claim: Claim<Answer = C::Answer, Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  loop {
    let ask = state.machine.step(&mut state.outbox);
    flush_outbox(&mut state.outbox, &state.facts, &state.observer);
    match ask {
      Ask::Go => {}
      Ask::Park => rest().await,
      Ask::Yield => R::yield_now().await,
      Ask::Build => {
        let built = match state.build.get().map(std::sync::Arc::as_ref) {
          Some(factory) => {
            match run_build(
              factory,
              state.member,
              state.machine.heartbeat(),
              &state.observer,
            )
            .await
            {
              BuildPolled::Fenced => {
                state.machine.build_fenced();
                continue;
              }
              BuildPolled::Ready(result) => match result.into_inner() {
                Some(result) => finish_build_outcome(
                  Ok(result),
                  &mut state.body,
                  &mut state.launch_error,
                  &state.observer,
                ),
                None => BuildEnd::Panicked(Utf8Bytes::from_static("build result missing")),
              },
              BuildPolled::Panicked(payload) => match payload.into_inner() {
                Some(payload) => finish_build_outcome(
                  Err(payload),
                  &mut state.body,
                  &mut state.launch_error,
                  &state.observer,
                ),
                None => BuildEnd::Panicked(Utf8Bytes::from_static("build panicked")),
              },
            }
          }
          None => BuildEnd::Panicked(Utf8Bytes::from_static("build factory missing")),
        };
        state.machine.built(built);
      }
      Ask::Call => {
        let Some(body) = state.body.get_mut() else {
          state
            .machine
            .called(CallEnd::Ended(Ended::returned(Ok(()))));
          continue;
        };
        let ended = {
          let Some(mut lending) = state.machine.lend() else {
            state.machine.called(CallEnd::Fenced);
            continue;
          };
          let around = Around {
            cleanup: lending.cleanup(),
            ends: lending.ends(),
            observer: &state.observer,
          };
          // `lending`'s drop returns what its doors caught.
          match lending.call() {
            Some((call, doors)) => {
              let mut observed = ObservedDoors::new(doors, &state.observer);
              C::call(body, call, &mut observed, around).await
            }
            None => CallEnd::Ended(Ended::returned(Ok(()))),
          }
        };
        // Nothing is awaited between a call's end and this.
        state.machine.called(ended);
      }
      Ask::Finish => {
        let ended = match (state.body.get_mut(), state.machine.lend_tail()) {
          (Some(body), Some(mut lending)) => {
            let around = Around {
              cleanup: lending.cleanup(),
              ends: lending.ends(),
              observer: &state.observer,
            };
            // `lending`'s drop returns what its doors caught.
            let (stream, doors) = lending.split();
            let mut observed = ObservedDoors::new(doors, &state.observer);
            C::finish(body, stream, &mut observed, around).await
          }
          (None, _) => FinishEnd::Returned,
          (Some(_), None) => FinishEnd::Fenced,
        };
        // Nothing is awaited between a call's end and this.
        state.machine.finish_ended(ended);
      }
      Ask::DropState => {
        if let Some(body) = state.body.take() {
          let_go_telling(body, &state.observer);
        }
        state.machine.state_dropped();
      }
      Ask::End(end) => return end,
    }
  }
}

/// Holds the attended member task ahead of its [`ExitGuard`] so struct field drop order always
/// lets go of the machine, hands, body state, build factory, facts sender, and observer before
/// [`ExitGuard`] sends the end fact — whether dropped unpolled, cancelled mid-poll, or finished.
struct TaskRunner<F> {
  task: Option<F>,
  exit_guard: ExitGuard,
}

/// Runs one generation of a task member to completion, inside [`attended`].
pub(crate) fn task_loop<R, B, C, N, D>(args: TaskArgs<B, N, D>) -> impl Future<Output = ()> + Send
where
  R: RuntimeLite,
  B: AsyncBuild,
  C: OnTask<Body = B::State, Item = N::Item, Stream = N::Stream, Made = N::Made>,
  C::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
  N: Intake + Send,
  N::Item: Sync,
  N::Stream: Send,
  N::Claim: Claim<Answer = C::Answer, Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  let TaskArgs {
    member,
    label,
    words,
    member_waker,
    seed,
    shares,
    facts,
    exit_guard,
    observer,
    build,
    launch_error,
  } = args;

  let waker = Waker::from(std::sync::Arc::clone(&member_waker));
  let state = TaskState {
    member,
    machine: Loop::new(
      member,
      MemberKind::Task,
      words,
      waker,
      seed,
      Hands::new(member, label, shares),
    ),
    outbox: Outbox::default(),
    body: Held::empty(),
    launch_error,
    build: Held::new(build),
    facts: Held::new(facts),
    observer: Held::new(observer),
    _call: PhantomData,
  };
  let task = attended(member_waker, drive_task::<R, B, C, N, D>(state));
  let runner = TaskRunner {
    task: Some(task),
    exit_guard,
  };
  async move {
    let mut runner = runner;
    let outcome = {
      let task = runner
        .task
        .take()
        .expect("task runner polls its attended future once");
      task.await
    };
    match outcome {
      Ok(end) => runner.exit_guard.tell(end),
      Err(payload) => {
        drop(payload);
        runner.exit_guard.crashed();
      }
    }
  }
}
