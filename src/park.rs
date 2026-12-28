#![allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
//! What runs a member: its generation's waker, which marks each wake in the run word and then
//! wakes what stands behind it; a thread's park, the one door that enters and leaves a thread's
//! polls; a task's two wrappers and its park; and two small drivers of futures, `race` and
//! `park_on`.
//!
//! No lock of the crate's own is held while a waker is woken, cloned or dropped.

use core::{
  any::Any,
  future::{Future, poll_fn},
  mem,
  panic::AssertUnwindSafe,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  panic::{catch_unwind, resume_unwind},
  task::Wake,
};

use crate::{
  Activity,
  cell::clone_waker,
  claim::{discard, dispose},
  heartbeat::{Beat, Fenced, Heartbeat, RunWord},
  held::Held,
  sync::{
    AtomicBool, Mutex, Ordering, lock,
    thread::{self, Thread},
  },
};

/// What runs a member: one generation's waker, with which every poll of that member is made.
///
/// Called, it sets the generation's woken mark FIRST, and then wakes what stands behind it: the
/// thread that last parked through it, or the runtime's waker of its task's last poll. Its one
/// allocation holds the run word and what it wakes, and nothing else: no cell, no claim, no clone
/// of the downstream, no receiver. So its last drop drops nothing of the team's, wherever it runs.
pub(crate) struct MemberWaker {
  run: RunWord,
  target: Target,
}

/// What a generation's waker wakes, once it has set the woken mark.
enum Target {
  /// A thread: the handle of the thread that last parked through this waker, which that thread's
  /// park put there. A wake clones it under the lock, and unparks after it.
  Thread(Mutex<Option<Thread>>),
  /// A task: the runtime's waker of its last poll, which its wrapper put there. A wake takes it
  /// out under the lock, and wakes it by value after it. The place holds it so that its last drop,
  /// with the generation's last waker, never unwinds.
  Task(Mutex<Held<Waker>>),
  /// A resident thread under the `Stepper`: its seam, and the resident it names.
  #[cfg(all(feature = "test-util", not(loom)))]
  Stepped {
    stepper: std::sync::Arc<dyn Stepping>,
    resident: crate::Member,
  },
}

impl MemberWaker {
  /// The waker of a generation that a thread runs, with no thread in place yet. Its run word reads
  /// no wake.
  pub(crate) fn thread() -> std::sync::Arc<Self> {
    Self::over(Target::Thread(Mutex::new(None)))
  }

  /// The waker of a generation that a task runs, with no runtime's waker in place yet. Its run word
  /// reads no wake.
  pub(crate) fn task() -> std::sync::Arc<Self> {
    Self::over(Target::Task(Mutex::new(Held::empty())))
  }

  /// The waker of a generation that a thread runs under the `Stepper`: a wake marks `resident` as
  /// able to run, and a park waits until `stepper` lets it run. Its run word reads no wake.
  #[cfg(all(feature = "test-util", not(loom)))]
  pub(crate) fn stepped(
    stepper: std::sync::Arc<dyn Stepping>,
    resident: crate::Member,
  ) -> std::sync::Arc<Self> {
    Self::over(Target::Stepped { stepper, resident })
  }

  fn over(target: Target) -> std::sync::Arc<Self> {
    std::sync::Arc::new(Self {
      run: RunWord::new(),
      target,
    })
  }

  pub(crate) const fn run(&self) -> &RunWord {
    &self.run
  }

  /// A member that gives its turn over and stays able to run, with no park between. A thread's own
  /// scheduler shares the machine out, and a task yields to its runtime: for both this does
  /// nothing. Under the `Stepper` its resident lets another be chosen, and returns once it is
  /// chosen again.
  pub(crate) fn hand_over(&self) {
    #[cfg(all(feature = "test-util", not(loom)))]
    if let Target::Stepped { stepper, resident } = &self.target {
      stepper.runnable(*resident);
      stepper.parked(*resident);
      // That turn's wait took one wake, and a wake that came inside the poll was merged with it:
      // the woken mark still says so, and the next park must find that wake.
      if self.run.is_woken() {
        stepper.runnable(*resident);
      }
    }
  }

  /// The generation has ended. Under the `Stepper` its resident is never chosen again; anywhere
  /// else this does nothing.
  pub(crate) fn ended(&self) {
    #[cfg(all(feature = "test-util", not(loom)))]
    if let Target::Stepped { stepper, resident } = &self.target {
      stepper.ended(*resident);
    }
  }

  /// One wake: the woken mark first, then what stands behind it, with no lock held.
  fn wake_member(&self) {
    self.run.wake();
    match &self.target {
      Target::Thread(place) => {
        let thread = lock(place).clone();
        if let Some(thread) = thread {
          thread.unpark();
        }
      }
      Target::Task(place) => {
        let waker = lock(place).take();
        if let Some(waker) = waker {
          waker.wake();
        }
      }
      #[cfg(all(feature = "test-util", not(loom)))]
      Target::Stepped { stepper, resident } => stepper.runnable(*resident),
    }
  }

  /// A task's poll begins: `runtime`, the waker its runtime polled it with, stands in the task's
  /// place. It is cloned FIRST, with no lock held, under a catch; then ONE hold of the place's lock
  /// keeps the waker there where `will_wake` reads it as the same one, and else puts the clone in
  /// its place. Whichever of the two goes is let go once the lock is let go, under a catch, and
  /// what its drop panicked with is disposed of. A clone that panics leaves the place as it was,
  /// and its panic is answered. A waker of a thread, or under the `Stepper`, has no such place.
  ///
  /// It costs one clone of the runtime's waker at every poll, also where the place holds that waker
  /// already: so the lock is taken once, and no code of the runtime's runs under it.
  pub(crate) fn attend(&self, runtime: &Waker) -> Result<(), Box<dyn Any + Send>> {
    let Target::Task(place) = &self.target else {
      return Ok(());
    };
    // The closure clones the runtime's waker alone, and touches nothing of the crate's.
    let fresh = catch_unwind(AssertUnwindSafe(|| clone_waker(runtime)))?;
    let gone = {
      let mut place = lock(place);
      match place.get() {
        Some(kept) if kept.will_wake(runtime) => Some(fresh),
        _ => place.replace(fresh),
      }
    };
    if let Some(gone) = gone {
      discard(gone);
    }
    Ok(())
  }
}

/// A wake of the member, through [`wake_member`](MemberWaker::wake_member). The crate's own wakes
/// of it, on its driver's paths and its members', are made under a catch. A wake that a body or a
/// node below keeps, and makes on its own thread after the crate's poll has returned, runs the
/// runtime's waker inside that caller's own call: a panic of it goes to that caller, as a panic of
/// any runtime's code in a call that the caller makes does.
///
/// The member's state is whole either way. The woken mark is set first; no lock of the crate's is
/// held while the wake is handed on, since the handle and the runtime's waker are taken out under
/// the place's lock, and woken after it is let go; and a task's place is left empty, for its next
/// poll's waker, whether the runtime's wake returns or panics.
impl Wake for MemberWaker {
  fn wake(self: std::sync::Arc<Self>) {
    self.wake_member();
  }

  fn wake_by_ref(self: &std::sync::Arc<Self>) {
    self.wake_member();
  }
}

/// The `Stepper`'s seam, under `test-util` alone: the three doors through which a resident thread
/// is scheduled one at a time.
#[cfg(all(feature = "test-util", not(loom)))]
pub(crate) trait Stepping: Send + Sync {
  /// `resident` was woken: it reads able to run. It never waits.
  fn runnable(&self, resident: crate::Member);

  /// `resident` parks: this returns once the `Stepper` lets it run.
  fn parked(&self, resident: crate::Member);

  /// `resident`'s generation has ended: it is never chosen again.
  fn ended(&self, resident: crate::Member);
}

/// A thread's park through its generation's waker: the one door that leaves and enters a poll for
/// a thread. In order:
/// 1. the poll ends: [`RunWord::leave`];
/// 2. the thread that parks puts its own handle in the waker's place, where the place is empty or
///    holds another thread's; what it replaced is dropped once the lock is let go;
/// 3. only then, while the woken mark reads clear, it parks, and a spurious return parks again;
/// 4. the next poll begins: [`RunWord::enter`].
///
/// A wake sets the mark and then reads the place, and a park writes the place and then reads the
/// mark: one of the two sees the other. So a thread that parks returns at the next wake, whichever
/// thread it is: a body may move its door to another thread, which then parks there. A
/// generation's words are born with the woken mark set, so a member's thread begins by this door:
/// its first park returns at once, with its handle in place and its first poll entered.
///
/// Under the `Stepper` a park waits for the resident's turn, once on every park and again while
/// the woken mark reads clear. A task never parks here: its wrapper ends and begins its polls.
pub(crate) fn park(member: &MemberWaker) {
  debug_assert!(
    !matches!(member.target, Target::Task(_)),
    "a task parks through its wrapper, and not through a thread's park"
  );
  member.run.leave();
  match &member.target {
    Target::Thread(place) => {
      let me = thread::current();
      let replaced = {
        let mut place = lock(place);
        if place.as_ref().is_some_and(|thread| thread.id() == me.id()) {
          Some(me)
        } else {
          place.replace(me)
        }
      };
      drop(replaced);
      while !member.run.is_woken() {
        thread::park();
      }
    }
    Target::Task(_) => {}
    #[cfg(all(feature = "test-util", not(loom)))]
    Target::Stepped { stepper, resident } => {
      stepper.parked(*resident);
      while !member.run.is_woken() {
        stepper.parked(*resident);
      }
    }
  }
  member.run.enter();
}

/// A wrapper's place for the future it wraps: whatever way the wrapper ends, the future is let go
/// in its place, under a catch, and what its drop panicked with is disposed of. That holds where
/// the future answered, where it panicked, where its call was fenced, and where the wrapper itself
/// is dropped while the future is pending: no drop of the future's runs outside a catch, and none
/// beside a value that the wrapper hands back.
pub(crate) struct Pinned<'a, F>(Pin<&'a mut Option<F>>);

impl<'a, F> Pinned<'a, F> {
  /// The place of the future that `slot` holds.
  pub(crate) const fn new(slot: Pin<&'a mut Option<F>>) -> Self {
    Self(slot)
  }

  /// The future, where it is still in its place.
  pub(crate) fn future(&mut self) -> Option<Pin<&mut F>> {
    self.0.as_mut().as_pin_mut()
  }

  /// Puts `future` into the place, which is empty: none was there yet, or it was let go.
  pub(crate) fn fill(&mut self, future: F) {
    debug_assert!(self.0.is_none(), "a future goes under a catch, not here");
    self.0.set(Some(future));
  }

  /// Lets the future go in its place, under a catch.
  pub(crate) fn let_go(&mut self) {
    let_go_in_place(self.0.as_mut());
  }

  /// Lets the future go in its place, under a catch, as [`let_go`](Self::let_go) does; what its
  /// drop panicked with goes into `payloads`, held, for its caller's guard, and is not dropped
  /// here.
  pub(crate) fn let_go_into(&mut self, payloads: &mut Vec<Held<Box<dyn Any + Send>>>) {
    let mut slot = self.0.as_mut();
    // The closure sets the slot alone: an unwind out of the drop leaves the slot empty.
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| slot.set(None))) {
      payloads.push(Held::new(payload));
    }
  }
}

impl<F> Drop for Pinned<'_, F> {
  /// Never unwinds: the future is let go under a catch.
  fn drop(&mut self) {
    let_go_in_place(self.0.as_mut());
  }
}

/// The wrapper around a task member's whole future, and its catch.
///
/// At each poll: the runtime's waker goes in the generation's place, as a wake finds it there;
/// then the poll begins, [`RunWord::enter`]; then `inner` is polled with the generation's own
/// waker, under a catch; then the poll ends, [`RunWord::leave`], on every path. It answers what
/// `inner` answered, or what a poll of it panicked with, held until its caller takes it out for its
/// guard, so that an answer dropped with it lets it go under a catch. The wrapper holds the future
/// from the moment it is made: the future is let go in its place, under a catch, as soon as it
/// answered or panicked, and so is a future that is pending, or was never polled, when the wrapper
/// is dropped.
pub(crate) fn attended<F: Future>(
  member: std::sync::Arc<MemberWaker>,
  inner: F,
) -> impl Future<Output = Result<F::Output, Held<Box<dyn Any + Send>>>> {
  let inner = Held::new(inner);
  async move {
    let inner = pin!(inner.into_inner());
    let mut inner = Pinned::new(inner);
    let waker = Waker::from(std::sync::Arc::clone(&member));
    poll_fn(|cx| {
      if let Err(payload) = member.attend(cx.waker()) {
        // A runtime's waker that cannot be kept would leave the task with no wake: the clone's
        // panic ends it, as a panic of a poll does.
        inner.let_go();
        return Poll::Ready(Err(Held::new(payload)));
      }
      member.run.enter();
      // The closure polls the pinned future alone: one that unwinds is let go below, whole or not.
      let polled = catch_unwind(AssertUnwindSafe(|| match inner.future() {
        Some(future) => future.poll(&mut Context::from_waker(&waker)),
        None => Poll::Pending,
      }));
      member.run.leave();
      match polled {
        Ok(Poll::Ready(output)) => {
          // The output is held here while the future goes: nothing unwinds beside it.
          inner.let_go();
          Poll::Ready(Ok(output))
        }
        Ok(Poll::Pending) => Poll::Pending,
        Err(payload) => {
          inner.let_go();
          Poll::Ready(Err(Held::new(payload)))
        }
      }
    })
    .await
  }
}

/// How a body's call ended, inside its wrapper. What it holds of the caller's is held until its
/// caller takes it out, so that an answer dropped with it lets it go under a catch.
pub(crate) enum Called<T> {
  /// It returned this.
  Returned(Held<T>),
  /// A poll of it panicked, with this.
  Panicked(Held<Box<dyn Any + Send>>),
  /// A write that begins a poll met the fence: the call's future was polled no more, and was let
  /// go.
  Fenced,
}

impl<T> Called<T> {
  /// What the call returned, taken out for its caller: `None` where it panicked, or met the fence,
  /// and what it panicked with is let go under a catch.
  pub(crate) fn into_returned(self) -> Option<T> {
    match self {
      Self::Returned(returned) => returned.into_inner(),
      Self::Panicked(_) | Self::Fenced => None,
    }
  }
}

/// The write that begins a poll inside a body's call: where the word the member last wrote, in
/// `beat`, has the call bit and a wait's activity, one write of `Working`, with the call bit, and
/// with the stage and the door bit as that word has them. A door that the body polls then writes
/// its wait's word again. A write that meets the fence answers [`Fenced`].
pub(crate) fn begin_call_poll(heartbeat: &Heartbeat, beat: &Beat) -> Result<(), Fenced> {
  let kept = beat.reading();
  if kept.call && kept.activity != Activity::Working {
    heartbeat.set(beat, Activity::Working, kept.stage, true, kept.door)?;
  }
  Ok(())
}

/// The wrapper around the future of a body's call, inside a task member's own future.
///
/// Inside a call a poll begins as the body's: [`begin_call_poll`] writes `Working` with the call
/// bit and the kept stage and door bit where the last write was a wait's, and `cleanup` runs the
/// cleanup of any door that ended or was let go while leaving a parked wait behind, both before
/// polling the future and after a poll that answers `Pending` or `Ready`, forwarding any caught
/// panics itself so none are retained across pending polls. A write that meets the fence ends the
/// call: its future is polled no more, it is let go in its place under a catch, and the wrapper
/// answers [`Called::Fenced`]. Otherwise the future is polled under a catch, and the wrapper
/// answers how the call ended. The call bit is the word that tells it a call is alive: no flag is
/// added.
///
/// The wrapper holds the call's future from the moment it is made. The future is let go in its
/// place, under a catch, on every way the call ends, before the wrapper answers, and where the
/// wrapper is dropped while the call is pending, or before it was polled: what its drop panicked
/// with is disposed of, and a value that the call returned is never beside that drop.
pub(crate) fn in_call<F: Future>(
  heartbeat: &Heartbeat,
  beat: &Beat,
  mut cleanup: impl FnMut() -> Result<(), Fenced>,
  call: F,
) -> impl Future<Output = Called<F::Output>> {
  let call = Held::new(call);
  async move {
    let call = pin!(call.into_inner());
    let mut call = Pinned::new(call);
    poll_fn(|cx| {
      if begin_call_poll(heartbeat, beat).is_err() || cleanup().is_err() {
        call.let_go();
        return Poll::Ready(Called::Fenced);
      }
      // The closure polls the pinned future alone: one that unwinds is let go below, whole or not.
      let polled = catch_unwind(AssertUnwindSafe(|| match call.future() {
        Some(future) => future.poll(cx),
        None => Poll::Pending,
      }));
      match polled {
        Ok(Poll::Ready(output)) => {
          // The returned value is held here while the future goes: nothing unwinds beside it.
          let output = Held::new(output);
          call.let_go();
          if cleanup().is_err() {
            return Poll::Ready(Called::Fenced);
          }
          Poll::Ready(Called::Returned(output))
        }
        Ok(Poll::Pending) => {
          if cleanup().is_err() {
            call.let_go();
            return Poll::Ready(Called::Fenced);
          }
          Poll::Pending
        }
        Err(payload) => {
          call.let_go();
          Poll::Ready(Called::Panicked(Held::new(payload)))
        }
      }
    })
    .await
  }
}

/// Lets the future in `slot` go in its place, under a catch: what its drop panicked with is
/// disposed of, and the slot reads empty either way.
pub(crate) fn let_go_in_place<F>(mut slot: Pin<&mut Option<F>>) {
  // The closure holds the slot alone, which an assignment leaves holding `None` even where the
  // future's drop unwinds.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(|| slot.set(None))) {
    dispose(payload);
  }
}

/// A task's park: a future that answers `Pending` once, and `Ready` at its next poll. The wrapper
/// ends the poll around that `Pending`, and the generation's waker brings the next one.
pub(crate) async fn rest() {
  let mut rested = false;
  poll_fn(|_| {
    if mem::replace(&mut rested, true) {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
}

/// What a [`race`] answers: which of its two futures answered first, or what a poll of one panicked
/// with; and what the drops of the two panicked with as the race let them go. Every payload is its
/// caller's, for its guard: the race drops none of them. Each is held until its caller takes it
/// out for that guard, so that one still held where the answer is dropped is let go under a
/// catch, and no drop of the answer unwinds.
pub(crate) struct Race<A, B> {
  /// The answer, or what a poll panicked with.
  pub(crate) raced: Result<Raced<A, B>, Held<Box<dyn Any + Send>>>,
  /// What the futures' drops panicked with, in the order they were let go.
  pub(crate) left: Vec<Held<Box<dyn Any + Send>>>,
}

/// Which of two futures answered first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Raced<A, B> {
  /// The first answered this.
  First(A),
  /// The second answered this, while the first had not answered.
  Second(B),
}

/// Waits for the first of two futures to answer. It is biased to `first`: each poll polls `first`
/// before `second`, so where both are ready, `first` answers, and `second` is not polled.
///
/// Each poll of the two is made under one catch: a poll that panics, as a poll of an empty
/// receiver does where the clone of the waker it registers panics, ends the race. Both futures
/// are let go once that catch is left, and the race answers what the poll panicked with, so that
/// its caller ends in order, and keeps that payload for its guard.
///
/// The race holds both futures from the moment it is made. Once it answers, it lets each go in its
/// place, under a catch of its own, before it hands the answer back, and hands back with the
/// answer what each drop panicked with, dropping none: the race runs on the driver's path, and
/// those payloads are for the driver's guard. Where the race is dropped, polled or not, each
/// future is let go under a catch, and what its drop panicked with is disposed of, as an implicit
/// drop has nobody to hand it to.
pub(crate) fn race<A: Future, B: Future>(
  first: A,
  second: B,
) -> impl Future<Output = Race<A::Output, B::Output>> {
  let (first, second) = (Held::new(first), Held::new(second));
  async move {
    let first = pin!(first.into_inner());
    let mut first = Pinned::new(first);
    let second = pin!(second.into_inner());
    let mut second = Pinned::new(second);
    poll_fn(|cx| {
      // The closure polls the two pinned futures alone: a poll that unwinds leaves them in their
      // places, and they are let go below, once the catch is left.
      let polled = catch_unwind(AssertUnwindSafe(|| {
        if let Some(Poll::Ready(output)) = first.future().map(|future| future.poll(cx)) {
          return Poll::Ready(Raced::First(output));
        }
        match second.future().map(|future| future.poll(cx)) {
          Some(Poll::Ready(output)) => Poll::Ready(Raced::Second(output)),
          Some(Poll::Pending) | None => Poll::Pending,
        }
      }));
      let raced = match polled {
        Ok(Poll::Pending) => return Poll::Pending,
        Ok(Poll::Ready(raced)) => Ok(raced),
        Err(payload) => Err(Held::new(payload)),
      };
      let mut left = Vec::new();
      first.let_go_into(&mut left);
      second.let_go_into(&mut left);
      Poll::Ready(Race { raced, left })
    })
    .await
  }
}

/// Drives `future` to its end on this thread, which is no member's, parking between its polls. A
/// member never calls it: its waits rest in its cells, and its thread parks through
/// [`park`].
///
/// The future is held in its place from the start, and let go under a catch before its output is
/// handed back. Each poll of it is made under a catch: a poll that panics leaves the future in its
/// place, which is let go once the catch is left, and only then does the panic go on.
///
/// Its waker notes each wake in a flag of its own before it unparks the thread: after a poll that
/// answers `Pending`, the flag is taken, and the future is polled again where it was set, and the
/// thread parks only until it is set. So a wake is kept even where the future's poll took the
/// thread's park token itself, as code that parks with a timeout does.
pub(crate) fn park_on<F: Future>(future: F) -> F::Output {
  let future = pin!(Some(future));
  let mut future = Pinned::new(future);
  let unparker = std::sync::Arc::new(Unparker {
    thread: thread::current(),
    woken: AtomicBool::new(false),
  });
  let waker = Waker::from(std::sync::Arc::clone(&unparker));
  let mut cx = Context::from_waker(&waker);
  loop {
    // The closure polls the pinned future alone: a poll that unwinds leaves it in its place.
    let polled = catch_unwind(AssertUnwindSafe(|| {
      future.future().map(|future| future.poll(&mut cx))
    }));
    match polled {
      Ok(Some(Poll::Ready(output))) => {
        future.let_go();
        return output;
      }
      Ok(Some(Poll::Pending) | None) => {}
      Err(payload) => {
        future.let_go();
        resume_unwind(payload);
      }
    }
    while !unparker.woken.swap(false, Ordering::SeqCst) {
      thread::park();
    }
  }
}

/// `park_on`'s waker: it notes the wake, and then unparks the thread that drives the future.
struct Unparker {
  thread: Thread,
  /// Set by each wake, before its unpark; taken by the thread before it parks.
  woken: AtomicBool,
}

impl Wake for Unparker {
  fn wake(self: std::sync::Arc<Self>) {
    self.wake_by_ref();
  }

  /// The flag is set by a swap, as it is taken by one: every write of it reads the write before
  /// it, so its writes stand in one order, and the take that follows the unpark reads this wake. A
  /// model checker that orders a plain store against another thread's swaps only by what the
  /// storing thread has seen, as loom does, could otherwise let that take read the thread's own
  /// earlier take, and park the thread again with the unpark spent.
  fn wake_by_ref(self: &std::sync::Arc<Self>) {
    let _ = self.woken.swap(true, Ordering::SeqCst);
    self.thread.unpark();
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
