#![allow(dead_code, reason = "driven from the stepper's task")]
//! The `Stepper`'s scheduling core, under `test-util`: one lock, one condition variable, and no
//! atomics.
//!
//! Every resident thread parks through [`Stepping`], which hands control back to the single thread
//! running [`Core::step`]. One resident runs at a time, chosen by the caller's selector; a resident
//! that waits on something other than the crate's park waits on a [`Gate`]; and [`Core::release`]
//! unblocks every wait so a dropped runtime leaves no resident thread behind.

use core::task::Waker;
use std::{
  collections::{BTreeMap, BTreeSet},
  sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
  thread::{self, ThreadId},
};

use crate::{
  member::{Generation, Member, MemberIndex},
  park::Stepping,
};

/// Acquires `mutex`, recovering the inner value if another thread panicked while holding it.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Waits on `condvar` over `guard`, recovering the inner value if the lock was poisoned.
fn wait<'a, T>(condvar: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
  condvar.wait(guard).unwrap_or_else(PoisonError::into_inner)
}

/// Deterministic map key for a resident generation.
const fn key(member: Member) -> (MemberIndex, Generation) {
  (member.index(), member.generation())
}

/// The state of one enrolled resident.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Row {
  /// Parked at the seam, waiting for a wake.
  Parked,
  /// Eligible to be chosen by [`Core::step`] to enter a fresh poll.
  Runnable,
  /// Released from a [`Gate`] and eligible to resume its existing poll in [`Core::step`].
  GateReady,
  /// Currently holding the single run token.
  Running,
  /// Waiting at the named [`Gate`]; a wake never makes a gate row runnable.
  AtGate(u64),
}

impl Row {
  /// Whether a resident in this state can be selected by [`Core::step`].
  const fn is_eligible(self) -> bool {
    matches!(self, Self::Runnable | Self::GateReady)
  }
}

/// One resident's scheduling record under [`Core`]'s lock.
#[derive(Debug)]
struct Entry {
  member: Member,
  state: Row,
  /// Whether the resident is held out of selection while still keeping its wakes.
  held: bool,
  /// Whether a wake arrived while running or at a gate, or after [`Core::release`].
  woken: bool,
  /// Whether the resident has claimed its first run turn through [`Core::parked`].
  started: bool,
  /// Threads that have run this resident through [`Core::parked`] (its home thread plus any
  /// scoped helper that polled a migrated turn), so [`Gate::wait`] recognizes the active resident
  /// even after a helper returns to its home thread.
  threads: Vec<ThreadId>,
}

/// Everything the [`Core`]'s single lock guards.
struct State {
  rows: BTreeMap<(MemberIndex, Generation), Entry>,
  /// The resident currently holding the single run token, so [`Gate::wait`] recognizes it.
  running: Option<Member>,
  /// The stepper task's waker, stored while no resident is runnable.
  task_waker: Option<Waker>,
  /// Set by [`Core::release`]: every wait returns, gates are open, and future parks wait on wakes.
  released: bool,
  next_gate: u64,
  open_gates: BTreeSet<u64>,
}

/// The `Stepper`'s scheduling core.
///
/// Every transition is ordered by a single [`Mutex`] and [`Condvar`], with no atomics. No waker is
/// ever cloned, woken, or dropped while the lock is held.
pub(crate) struct Core {
  state: Mutex<State>,
  condvar: Condvar,
}

impl Core {
  /// A fresh core with no residents enrolled and not yet released.
  pub(crate) fn new() -> Arc<Self> {
    Arc::new(Self {
      state: Mutex::new(State {
        rows: BTreeMap::new(),
        running: None,
        task_waker: None,
        released: false,
        next_gate: 0,
        open_gates: BTreeSet::new(),
      }),
      condvar: Condvar::new(),
    })
  }

  /// Enrolls `resident` before its thread is started. Its row begins runnable so it waits for its
  /// first poll turn.
  pub(crate) fn enroll(&self, resident: Member) {
    let wake = {
      let mut state = lock(&self.state);
      let released = state.released;
      state.rows.insert(
        key(resident),
        Entry {
          member: resident,
          state: Row::Runnable,
          held: false,
          woken: released,
          started: false,
          threads: Vec::new(),
        },
      );
      if released {
        self.condvar.notify_all();
        None
      } else {
        state.task_waker.take()
      }
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }

  /// Steps one runnable, unheld resident, chosen by `choose`, blocking until that resident leaves
  /// the running state (parks, enters a gate, or ends) or the core is released.
  ///
  /// Answers `true` when a resident was stepped, and `false` when no unheld resident is runnable
  /// (or the core has been released). In the parked case `waker` is kept, cloned outside the lock
  /// only when the stored slot is empty or does not match `waker`. `choose` runs outside the lock
  /// so a selector may inspect or signal the core without reentering its mutex.
  pub(crate) fn step(&self, waker: &Waker, choose: impl FnOnce(&[Member]) -> Member) -> bool {
    let mut choose = Some(choose);
    let mut fresh: Option<Waker> = None;
    let mut replaced: Option<Waker> = None;
    let mut wake_caller = false;
    let stepped = loop {
      let mut state = lock(&self.state);
      if state.released {
        break false;
      }
      let runnable: Vec<Member> = state
        .rows
        .values()
        .filter(|entry| entry.state.is_eligible() && !entry.held)
        .map(|entry| entry.member)
        .collect();
      if !runnable.is_empty() {
        let Some(selector) = choose.take() else {
          // A previous selection became ineligible while `choose` ran, yet another resident is
          // still eligible: wake the caller's task so the next poll supplies a fresh selector.
          wake_caller = true;
          break false;
        };
        drop(state);
        let chosen = selector(&runnable);
        let mut state = lock(&self.state);
        if state.released {
          break false;
        }
        if let Some(entry) = state.rows.get_mut(&key(chosen))
          && entry.state.is_eligible()
          && !entry.held
        {
          entry.state = Row::Running;
          self.condvar.notify_all();
          while !state.released
            && state
              .rows
              .get(&key(chosen))
              .is_some_and(|entry| matches!(entry.state, Row::Running))
          {
            state = wait(&self.condvar, state);
          }
          break true;
        }
        continue;
      }
      if state
        .task_waker
        .as_ref()
        .is_some_and(|kept| kept.will_wake(waker))
      {
        break false;
      }
      if let Some(waker) = fresh.take() {
        replaced = state.task_waker.replace(waker);
        break false;
      }
      drop(state);
      fresh = Some(waker.clone());
    };
    drop(fresh);
    drop(replaced);
    if wake_caller {
      waker.wake_by_ref();
    }
    stepped
  }

  /// Holds `resident` out of selection while preserving its wakes.
  pub(crate) fn hold(&self, resident: Member) {
    let mut state = lock(&self.state);
    if let Some(entry) = state.rows.get_mut(&key(resident)) {
      entry.held = true;
    }
  }

  /// Releases a hold on `resident`, waking the stepper task if the resident is runnable.
  pub(crate) fn let_run(&self, resident: Member) {
    let wake = {
      let mut state = lock(&self.state);
      let mut wake = None;
      let released = state.released;
      if let Some(entry) = state.rows.get_mut(&key(resident)) {
        entry.held = false;
        if !released && entry.state.is_eligible() {
          wake = state.task_waker.take();
        }
      }
      wake
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }

  /// Releases the core, as at the `Stepper`'s drop: every wait in progress returns, every gate is
  /// treated as open, and subsequent parks wait on their own row's wakes.
  pub(crate) fn release(&self) {
    let wake = {
      let mut state = lock(&self.state);
      state.released = true;
      for entry in state.rows.values_mut() {
        if entry.state.is_eligible() || (matches!(entry.state, Row::Running) && !entry.started) {
          entry.woken = true;
        }
      }
      self.condvar.notify_all();
      state.task_waker.take()
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }

  /// Creates a new closed [`Gate`] bound to this core.
  pub(crate) fn gate(self: &Arc<Self>) -> Gate {
    let mut state = lock(&self.state);
    let id = state.next_gate;
    state.next_gate = state.next_gate.saturating_add(1);
    Gate {
      core: Arc::clone(self),
      id,
    }
  }

  /// Whether `resident` is currently marked [`Row::Running`].
  #[cfg(test)]
  pub(crate) fn is_running(&self, resident: Member) -> bool {
    lock(&self.state)
      .rows
      .get(&key(resident))
      .is_some_and(|entry| matches!(entry.state, Row::Running))
  }

  /// How many live resident rows are currently stored in the core.
  #[cfg(test)]
  pub(crate) fn row_count(&self) -> usize {
    lock(&self.state).rows.len()
  }
}

impl Stepping for Core {
  fn runnable(&self, resident: Member) {
    let wake = {
      let mut state = lock(&self.state);
      let mut wake = None;
      if state.released {
        if let Some(entry) = state.rows.get_mut(&key(resident)) {
          entry.woken = true;
        }
        self.condvar.notify_all();
      } else if let Some(entry) = state.rows.get_mut(&key(resident)) {
        match entry.state {
          Row::Parked => {
            entry.state = Row::Runnable;
            if !entry.held {
              wake = state.task_waker.take();
            }
          }
          Row::Running => {
            entry.woken = true;
          }
          Row::AtGate(_) => {
            entry.woken = true;
          }
          Row::GateReady => {
            entry.woken = true;
          }
          Row::Runnable => {}
        }
      }
      wake
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }

  fn parked(&self, resident: Member) {
    let mut state = lock(&self.state);
    if state.released {
      while state
        .rows
        .get(&key(resident))
        .is_some_and(|entry| !entry.woken)
      {
        state = wait(&self.condvar, state);
      }
      if let Some(entry) = state.rows.get_mut(&key(resident)) {
        entry.woken = false;
      }
      return;
    }
    let me = thread::current().id();
    let Some(entry) = state.rows.get_mut(&key(resident)) else {
      return;
    };
    if matches!(entry.state, Row::Running) && entry.started {
      entry.state = if entry.woken {
        entry.woken = false;
        Row::Runnable
      } else {
        Row::Parked
      };
      if state.running == Some(resident) {
        state.running = None;
      }
      self.condvar.notify_all();
    }
    while !state.released
      && state
        .rows
        .get(&key(resident))
        .is_some_and(|entry| !matches!(entry.state, Row::Running))
    {
      state = wait(&self.condvar, state);
    }
    if !state.released
      && let Some(entry) = state.rows.get_mut(&key(resident))
      && matches!(entry.state, Row::Running)
    {
      entry.started = true;
      if !entry.threads.contains(&me) {
        entry.threads.push(me);
      }
      state.running = Some(resident);
    }
  }

  fn ended(&self, resident: Member) {
    let mut state = lock(&self.state);
    if state.running == Some(resident) {
      state.running = None;
    }
    state.rows.remove(&key(resident));
    self.condvar.notify_all();
  }
}

/// A gate on which a resident (or a non-resident thread) can wait without holding the stepper's
/// single run token.
#[derive(Clone)]
pub(crate) struct Gate {
  core: Arc<Core>,
  id: u64,
}

impl Gate {
  /// Blocks until this gate is opened (or the core is released).
  ///
  /// When called on the currently running resident's thread, the resident's row moves to the gate
  /// state, releasing the stepper's run token, and waits until the gate opens and the resident is
  /// chosen again. On any other thread this is a plain wait until the gate opens or the core is
  /// released.
  pub(crate) fn wait(&self) {
    let mut state = lock(&self.core.state);
    if state.released || state.open_gates.contains(&self.id) {
      return;
    }
    let me = thread::current().id();
    let active_resident = state.running.filter(|&resident| {
      state
        .rows
        .get(&key(resident))
        .is_some_and(|entry| entry.threads.contains(&me))
    });
    if let Some(resident) = active_resident {
      if let Some(entry) = state.rows.get_mut(&key(resident)) {
        entry.state = Row::AtGate(self.id);
      }
      state.running = None;
      self.core.condvar.notify_all();
      while !state.released
        && state.rows.get(&key(resident)).is_some_and(|entry| {
          !(state.open_gates.contains(&self.id) && matches!(entry.state, Row::Running))
        })
      {
        state = wait(&self.core.condvar, state);
      }
      if !state.released
        && let Some(entry) = state.rows.get_mut(&key(resident))
        && matches!(entry.state, Row::Running)
      {
        entry.started = true;
        if !entry.threads.contains(&me) {
          entry.threads.push(me);
        }
        state.running = Some(resident);
      }
    } else {
      while !state.released && !state.open_gates.contains(&self.id) {
        state = wait(&self.core.condvar, state);
      }
    }
  }

  /// Opens the gate: every resident waiting at it becomes runnable, every non-resident waiter is
  /// unblocked, and the stepper task is woken if any unheld resident became runnable.
  pub(crate) fn open(&self) {
    let wake = {
      let mut state = lock(&self.core.state);
      if !state.open_gates.insert(self.id) {
        return;
      }
      let mut any_runnable = false;
      for entry in state.rows.values_mut() {
        if matches!(entry.state, Row::AtGate(id) if id == self.id) {
          entry.state = Row::GateReady;
          if !entry.held {
            any_runnable = true;
          }
        }
      }
      self.core.condvar.notify_all();
      if !state.released && any_runnable {
        state.task_waker.take()
      } else {
        None
      }
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }
}

#[cfg(test)]
mod tests;
