//! Tools for testing a team deterministically.
//!
//! - [`Gate`]: a one-shot latch that blocks threads and wakes awaiting tasks.
//! - [`Stepper`]: a deterministic scheduler for resident threads on a paused current-thread tokio
//!   runtime, paired with a [`fairlane::ManualClock`] and handed over through
//!   [`Parts::with_stepper`](crate::Parts::with_stepper) (or supply a clock alone with
//!   [`Parts::with_clock`](crate::Parts::with_clock)).
//! - [`Script`], [`Act`], and [`Scripted`]: inject panics, faults, forgotten answers, stalls, and
//!   signals into a [`Work`](crate::Work) or [`AsyncWork`](crate::AsyncWork) body by item
//!   coordinate.
//! - [`BuildAct`], [`ScriptedBuild`], and [`member`]: script build outcomes per member generation.
//! - [`Recorder`], [`Recorded`], [`Record`], [`Settlement`], and [`Passage`]: record what a team
//!   told its claims, observer, and downstream in one ordered log.
//!
//! # Example
//!
//! A deterministic test on a paused current-thread tokio runtime with a [`Stepper`], a scripted
//! panic on one item in a batch, and a [`Recorder`] reading the settled outcomes:
//!
//! ```rust
//! # if cfg!(miri) { return; }
//! use core::{convert::Infallible, num::NonZeroUsize};
//!
//! use resident::{
//!   Build, Claim, Deadline, Fault, Limit, Machine, Member, Outcome, OutcomeKind, Parts, Priority,
//!   Shutdown, TeamOptions, Turn, Unbuilt, Width, Work,
//!   fairlane::{self, LaneOptions},
//!   pooled,
//!   runtime::TokioRuntime,
//!   test_util::{Act, Recorder, Script, Scripted, Stepper},
//! };
//!
//! #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
//! struct Key(u64);
//!
//! impl From<&u64> for Key {
//!   fn from(&item: &u64) -> Self {
//!     Self(item)
//!   }
//! }
//!
//! struct Echo;
//!
//! impl Work for Echo {
//!   type Item = u64;
//!   type Output = Infallible;
//!   type Answer = u64;
//!   type Fault = &'static str;
//!   type Stream = ();
//!
//!   fn work(
//!     &mut self,
//!     _: &mut (),
//!     turn: &mut Turn<'_, Self>,
//!   ) -> Result<(), Fault<&'static str>> {
//!     for (at, &item) in turn.items().iter().enumerate() {
//!       let _ = turn.answer(at, item);
//!     }
//!     Ok(())
//!   }
//! }
//!
//! struct EchoBuild(Script<Key>);
//!
//! impl Build for EchoBuild {
//!   type State = Scripted<Echo, Key>;
//!   type Error = &'static str;
//!
//!   fn build(&self, _: Member) -> Result<Self::State, Unbuilt<&'static str>> {
//!     Ok(Scripted::new(Echo, self.0.clone()))
//!   }
//! }
//!
//! struct IdClaim(u64);
//!
//! impl Claim for IdClaim {
//!   type Answer = u64;
//!   type Fault = &'static str;
//!   type Origin = u64;
//!
//!   fn origin(&self) -> u64 {
//!     self.0
//!   }
//!
//!   fn settle(self, _: Outcome<u64, &'static str>) {}
//! }
//!
//! let rt = tokio::runtime::Builder::new_current_thread()
//!   .enable_time()
//!   .start_paused(true)
//!   .build()
//!   .unwrap();
//!
//! rt.block_on(async {
//!   let stepper = Stepper::install(7);
//!   let recorder = Recorder::<u64>::new();
//!   let script = Script::new().at(Key(2), Act::Panic);
//!
//!   let team = TeamOptions::new(
//!     "echo",
//!     Width::Fixed(NonZeroUsize::MIN),
//!     Limit::Unlimited,
//!     Limit::Unlimited,
//!   )
//!   .with_stall_notice(None);
//!   let lanes = fairlane::Options::<Priority>::from_fn(|_| {
//!     LaneOptions::new(NonZeroUsize::new(8).unwrap())
//!   });
//!   let resolved = pooled::Options::new(team, lanes)
//!     .with_batch(Priority::Batch, NonZeroUsize::new(3).unwrap())
//!     .with_batch_ceiling(Priority::Batch, NonZeroUsize::new(3).unwrap())
//!     .resolve(&Machine::with_cores(NonZeroUsize::MIN))
//!     .unwrap();
//!
//!   let (team, producer) = pooled::threads(
//!     TokioRuntime,
//!     resolved,
//!     Parts::new(EchoBuild(script), (), recorder.clone()).with_stepper(&stepper),
//!   )
//!   .await
//!   .unwrap()
//!   .into_parts();
//!
//!   for _ in 0..8 {
//!     tokio::task::yield_now().await;
//!   }
//!   for id in 1..=3 {
//!     producer
//!       .try_reserve(Priority::Batch)
//!       .unwrap()
//!       .send(id, recorder.record(IdClaim(id)))
//!       .unwrap();
//!   }
//!
//!   drop(producer);
//!   let report = team
//!     .shutdown(Shutdown::Graceful(Deadline::unlimited()))
//!     .await;
//!   assert_eq!(report.detached(), 0);
//!   assert_eq!(
//!     recorder.outcomes(),
//!     vec![
//!       (1, OutcomeKind::Answered),
//!       (2, OutcomeKind::Blamed),
//!       (3, OutcomeKind::Answered),
//!     ]
//!   );
//! });
//! ```

use core::{
  fmt,
  future::{Future, poll_fn},
  mem,
  task::{Poll, Waker},
};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use crate::{Generation, Member, MemberIndex};

pub use crate::stepper::Stepper;
pub use recorder::{Passage, Record, Recorded, Recorder, Settlement};
pub use script::{Act, BuildAct, Script, Scripted, ScriptedBuild};

mod recorder;
mod script;

/// Acquires `mutex`, reading through a poison so a panic in caller code leaves the tool usable.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Waits on `condvar` over `guard`, reading through a poison.
fn wait<'a, T>(condvar: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
  condvar.wait(guard).unwrap_or_else(PoisonError::into_inner)
}

/// A [`Member`] at place `index` and state `generation`, for naming a build's coordinate in a
/// test.
pub const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

/// Shared state of one [`Gate`].
struct Latch {
  state: Mutex<LatchState>,
  opened: Condvar,
}

/// What a [`Latch`]'s lock guards.
struct LatchState {
  open: bool,
  wakers: Vec<Waker>,
}

/// A latch that a test opens once. A clone is another handle of the same gate.
///
/// A member that a [`Stepper`] runs waits at a gate of [`Stepper::gate`]: a plain gate would keep
/// the one turn that the stepper gives out, and the test would stand still. A task may await
/// either. A dropped [`Stepper`] lets every [`wait`](Self::wait) at its gates return, open or not.
/// An [`opened`](Self::opened) that is awaited is not woken by that drop: it ends with its task.
#[derive(Clone)]
pub struct Gate {
  latch: Arc<Latch>,
  stepped: Option<crate::stepper::Gate>,
}

impl Gate {
  /// A closed plain gate.
  pub fn new() -> Self {
    Self::with_stepped(None)
  }

  /// A closed gate, backed by `stepped` when made by [`Stepper::gate`].
  pub(crate) fn with_stepped(stepped: Option<crate::stepper::Gate>) -> Self {
    Self {
      latch: Arc::new(Latch {
        state: Mutex::new(LatchState {
          open: false,
          wakers: Vec::new(),
        }),
        opened: Condvar::new(),
      }),
      stepped,
    }
  }

  /// Opens the gate, unblocking every waiting thread and waking every task awaiting
  /// [`opened`](Self::opened). A second call does nothing.
  pub fn open(&self) {
    let (was_open, wakers) = {
      let mut state = lock(&self.latch.state);
      if mem::replace(&mut state.open, true) {
        (true, Vec::new())
      } else {
        let wakers = mem::take(&mut state.wakers);
        self.latch.opened.notify_all();
        (false, wakers)
      }
    };
    if was_open {
      return;
    }
    if let Some(stepped) = &self.stepped {
      stepped.open();
    }
    for waker in wakers {
      waker.wake();
    }
  }

  /// Whether the gate has been opened.
  pub fn is_open(&self) -> bool {
    lock(&self.latch.state).open
  }

  /// Waits until the gate is opened.
  ///
  /// It blocks its thread. A task awaits [`opened`](Self::opened); and a test never calls `wait`
  /// on the thread that runs its runtime.
  pub fn wait(&self) {
    if let Some(stepped) = &self.stepped {
      stepped.wait();
      return;
    }
    let mut state = lock(&self.latch.state);
    while !state.open {
      state = wait(&self.latch.opened, state);
    }
  }

  /// Waits asynchronously until the gate is opened.
  pub fn opened(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
    let gate = self.clone();
    poll_fn(move |cx| {
      {
        let state = lock(&gate.latch.state);
        if state.open {
          return Poll::Ready(());
        }
        if state.wakers.iter().any(|kept| kept.will_wake(cx.waker())) {
          return Poll::Pending;
        }
      }
      let fresh = cx.waker().clone();
      let (ready, unused) = {
        let mut state = lock(&gate.latch.state);
        if state.open {
          (true, Some(fresh))
        } else if state.wakers.iter().any(|kept| kept.will_wake(&fresh)) {
          (false, Some(fresh))
        } else {
          state.wakers.push(fresh);
          (false, None)
        }
      };
      drop(unused);
      if ready {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
  }
}

impl Default for Gate {
  fn default() -> Self {
    Self::new()
  }
}

impl fmt::Debug for Gate {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let open = lock(&self.latch.state).open;
    f.debug_struct("Gate").field("open", &open).finish()
  }
}

#[cfg(test)]
mod tests;
