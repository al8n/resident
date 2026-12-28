//! The `Stepper`'s scheduling core, under `test-util`: one lock, one condition variable, and no
//! atomics.
//!
//! Every resident thread parks through [`Stepping`], which hands control back to the single thread
//! running [`Core::step`]. One resident runs at a time, chosen by the caller's selector; a resident
//! that waits on something other than the crate's park waits on a [`Gate`]; and [`Core::release`]
//! unblocks every wait so a dropped runtime leaves no resident thread behind.

#[cfg(test)]
use core::marker::PhantomData;
use core::{
  fmt,
  future::poll_fn,
  mem,
  task::{Poll, Waker},
};
#[cfg(test)]
use std::rc::Rc;
use std::{
  collections::BTreeMap,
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
  /// Registered before thread creation; ineligible until [`Core::activate`] succeeds.
  Starting,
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
  /// The resident's home thread, recorded at its first [`Core::parked`] turn.
  home: Option<ThreadId>,
  /// Stack of active delegated helper threads registered through [`Core::delegate`].
  delegated: Vec<(u64, ThreadId)>,
}

impl Entry {
  /// The thread currently holding execution ownership for this resident.
  fn active_owner(&self) -> Option<ThreadId> {
    self
      .delegated
      .last()
      .map(|&(_, thread)| thread)
      .or(self.home)
  }
}

/// Live state for one [`Gate`] under [`Core`]'s lock, removed when its last handle drops.
#[derive(Debug, Clone, Copy)]
struct GateEntry {
  handles: usize,
  open: bool,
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
  /// Set when this core's [`Stepper`] is handed to a team through `Parts::with_stepper`.
  handed: bool,
  next_gate: u64,
  gates: BTreeMap<u64, GateEntry>,
  #[cfg(test)]
  next_delegation: u64,
}

impl State {
  /// Whether gate `id` is open (or already retired).
  fn is_gate_open(&self, id: u64) -> bool {
    self.gates.get(&id).is_none_or(|entry| entry.open)
  }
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
        handed: false,
        next_gate: 0,
        gates: BTreeMap::new(),
        #[cfg(test)]
        next_delegation: 0,
      }),
      condvar: Condvar::new(),
    })
  }

  /// Registers `resident` before its thread is started. Its row stays ineligible until
  /// [`activate`](Self::activate) runs after thread creation succeeds, so a synchronous scheduler
  /// waker cannot select the resident before its thread exists. If thread creation fails, call
  /// [`ended`](Stepping::ended) to remove the registration.
  pub(crate) fn enroll(&self, resident: Member) {
    let mut state = lock(&self.state);
    let released = state.released;
    state.rows.insert(
      key(resident),
      Entry {
        member: resident,
        state: Row::Starting,
        held: false,
        woken: released,
        started: false,
        home: None,
        delegated: Vec::new(),
      },
    );
    if released {
      self.condvar.notify_all();
    }
  }

  /// Activates an enrolled `resident` after its thread has started, making its row runnable and
  /// waking the stepper task if the resident is not held.
  ///
  /// Calling this on a resident that was already activated, ended before activation, or is held
  /// does not wake the scheduler.
  pub(crate) fn activate(&self, resident: Member) {
    let wake = {
      let mut state = lock(&self.state);
      let released = state.released;
      let mut wake = None;
      if let Some(entry) = state.rows.get_mut(&key(resident))
        && matches!(entry.state, Row::Starting)
      {
        entry.state = Row::Runnable;
        if !released && !entry.held {
          wake = state.task_waker.take();
        }
      }
      wake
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
        let stale = state.task_waker.take();
        drop(state);
        drop(stale);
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
  #[cfg(test)]
  pub(crate) fn hold(&self, resident: Member) {
    let mut state = lock(&self.state);
    if let Some(entry) = state.rows.get_mut(&key(resident)) {
      entry.held = true;
    }
  }

  /// Releases a hold on `resident`, waking the stepper task if the resident is runnable.
  #[cfg(test)]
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
        if entry.state.is_eligible()
          || matches!(entry.state, Row::Starting)
          || (matches!(entry.state, Row::Running) && !entry.started)
        {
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
    state.gates.insert(
      id,
      GateEntry {
        handles: 1,
        open: false,
      },
    );
    Gate {
      core: Arc::clone(self),
      id,
    }
  }

  /// Registers the calling thread as the active delegated owner of `resident` until the returned
  /// [`Delegation`] guard is dropped on this thread.
  #[cfg(test)]
  pub(crate) fn delegate(self: &Arc<Self>, resident: Member) -> Delegation {
    let me = thread::current().id();
    let mut state = lock(&self.state);
    let token = state.next_delegation;
    state.next_delegation = state.next_delegation.saturating_add(1);
    if let Some(entry) = state.rows.get_mut(&key(resident)) {
      entry.delegated.push((token, me));
    }
    Delegation {
      core: Arc::clone(self),
      resident,
      token,
      _not_send: PhantomData,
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

  /// How many live gate entries are currently stored in the core.
  #[cfg(test)]
  pub(crate) fn gate_count(&self) -> usize {
    lock(&self.state).gates.len()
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
          Row::Starting | Row::Runnable => {}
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
    if !state.released {
      if let Some(entry) = state.rows.get_mut(&key(resident))
        && matches!(entry.state, Row::Running)
      {
        entry.started = true;
        if entry.home.is_none() {
          entry.home = Some(me);
        }
        state.running = Some(resident);
      }
    } else if let Some(entry) = state.rows.get_mut(&key(resident))
      && !entry.started
    {
      entry.started = true;
      entry.woken = false;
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

/// RAII guard registering the current thread as the active delegated owner of one resident.
///
/// Not `Send` or `Sync`, so ownership is acquired and revoked on the same delegated thread.
#[cfg(test)]
pub(crate) struct Delegation {
  core: Arc<Core>,
  resident: Member,
  token: u64,
  _not_send: PhantomData<Rc<()>>,
}

#[cfg(test)]
impl Drop for Delegation {
  fn drop(&mut self) {
    let mut state = lock(&self.core.state);
    if let Some(entry) = state.rows.get_mut(&key(self.resident)) {
      entry.delegated.retain(|&(token, _)| token != self.token);
    }
  }
}

/// A gate on which a resident (or a non-resident thread) can wait without holding the stepper's
/// single run token.
pub(crate) struct Gate {
  core: Arc<Core>,
  id: u64,
}

impl Clone for Gate {
  fn clone(&self) -> Self {
    let mut state = lock(&self.core.state);
    if let Some(entry) = state.gates.get_mut(&self.id) {
      entry.handles = entry.handles.saturating_add(1);
    }
    Self {
      core: Arc::clone(&self.core),
      id: self.id,
    }
  }
}

impl Drop for Gate {
  fn drop(&mut self) {
    let mut state = lock(&self.core.state);
    if let Some(entry) = state.gates.get_mut(&self.id) {
      entry.handles = entry.handles.saturating_sub(1);
      if entry.handles == 0 {
        state.gates.remove(&self.id);
      }
    }
  }
}

impl Gate {
  /// Blocks until this gate is opened (or the core is released).
  ///
  /// When called on the thread currently owning the running resident (its home thread, or the
  /// active delegated thread registered through [`Core::delegate`]), the resident's row moves to
  /// the gate state, releasing the stepper's run token, and waits until the gate opens and the
  /// resident is chosen again. On any other thread this is a plain wait until the gate opens or
  /// the core is released.
  pub(crate) fn wait(&self) {
    let mut state = lock(&self.core.state);
    if state.released || state.is_gate_open(self.id) {
      return;
    }
    let me = thread::current().id();
    let active_resident = state.running.filter(|&resident| {
      state
        .rows
        .get(&key(resident))
        .is_some_and(|entry| entry.active_owner() == Some(me))
    });
    if let Some(resident) = active_resident {
      if let Some(entry) = state.rows.get_mut(&key(resident)) {
        entry.state = Row::AtGate(self.id);
      }
      state.running = None;
      self.core.condvar.notify_all();
      while !state.released
        && state.rows.get(&key(resident)).is_some_and(|entry| {
          !(state.is_gate_open(self.id) && matches!(entry.state, Row::Running))
        })
      {
        state = wait(&self.core.condvar, state);
      }
      if !state.released
        && let Some(entry) = state.rows.get_mut(&key(resident))
        && matches!(entry.state, Row::Running)
      {
        entry.started = true;
        state.running = Some(resident);
      }
    } else {
      while !state.released && !state.is_gate_open(self.id) {
        state = wait(&self.core.condvar, state);
      }
    }
  }

  /// Opens the gate: every resident waiting at it becomes runnable, every non-resident waiter is
  /// unblocked, and the stepper task is woken if any unheld resident became runnable.
  pub(crate) fn open(&self) {
    let wake = {
      let mut state = lock(&self.core.state);
      let Some(entry) = state.gates.get_mut(&self.id) else {
        return;
      };
      if mem::replace(&mut entry.open, true) {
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

/// Deterministic seeded PRNG (splitmix64) for choosing among eligible residents.
struct Seeded(u64);

impl Seeded {
  const fn new(seed: u64) -> Self {
    Self(seed)
  }

  fn next(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
  }

  fn pick(&mut self, eligible: &[Member]) -> Member {
    let index = (self.next() as usize) % eligible.len();
    eligible[index]
  }
}

/// Deterministic scheduler task for a team's resident threads, paired with a
/// [`fairlane::ManualClock`] kept in step with the current-thread tokio runtime's paused clock.
///
/// One resident runs at a time, chosen from `seed`. A stepper belongs to one team alone: a test of
/// two teams installs two steppers on its one runtime, and a member waits at a gate from its own
/// team's [`Stepper::gate`].
pub struct Stepper {
  core: Arc<Core>,
  clock: fairlane::ManualClock,
  task: tokio::task::JoinHandle<()>,
}

impl fmt::Debug for Stepper {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Stepper").finish_non_exhaustive()
  }
}

impl Stepper {
  /// Starts a stepper task on the current-thread tokio runtime, choosing among runnable residents
  /// from `seed`.
  ///
  /// The runtime must be single-threaded (`current_thread`) with time paused: a runtime of several
  /// worker threads could run the supervisor and timers in parallel with a step, and wall-clock
  /// time would race the deterministic schedule.
  ///
  /// # Panics
  ///
  /// Where no tokio runtime is current on this thread, or its flavor is not
  /// [`RuntimeFlavor::CurrentThread`](tokio::runtime::RuntimeFlavor::CurrentThread).
  pub fn install(seed: u64) -> Self {
    let handle = tokio::runtime::Handle::current();
    assert!(
      matches!(
        handle.runtime_flavor(),
        tokio::runtime::RuntimeFlavor::CurrentThread
      ),
      "a stepper runs on a current-thread tokio runtime alone"
    );
    Self::spawn_on(&handle, seed)
  }

  /// Starts a stepper task on `handle` using `seed` for resident selection.
  pub(crate) fn spawn_on(handle: &tokio::runtime::Handle, seed: u64) -> Self {
    let core = Core::new();
    let clock = fairlane::ManualClock::new();
    let launch = {
      let _guard = handle.enter();
      tokio::time::Instant::now()
    };
    struct ReleaseOnDrop(Arc<Core>);

    impl Drop for ReleaseOnDrop {
      fn drop(&mut self) {
        self.0.release();
      }
    }

    const STEPS_PER_POLL: usize = 64;
    let release_guard = ReleaseOnDrop(Arc::clone(&core));
    let task_core = Arc::clone(&core);
    let task_clock = clock.clone();
    let mut prng = Seeded::new(seed);
    let task = handle.spawn(poll_fn(move |cx| {
      let _ = &release_guard;
      let sync_clock = || {
        let elapsed = tokio::time::Instant::now().saturating_duration_since(launch);
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        task_clock.set(fairlane::Moment::from_nanos(nanos));
      };
      sync_clock();
      let mut steps = 0usize;
      while steps < STEPS_PER_POLL && task_core.step(cx.waker(), |eligible| prng.pick(eligible)) {
        sync_clock();
        steps += 1;
      }
      if steps == STEPS_PER_POLL {
        cx.waker().wake_by_ref();
      }
      Poll::Pending
    }));
    Self { core, clock, task }
  }

  /// Returns a shared handle to the underlying scheduling core.
  #[cfg(test)]
  pub(crate) fn core(&self) -> Arc<Core> {
    Arc::clone(&self.core)
  }

  /// Returns a clone of the team's manual clock kept in sync with the runtime clock.
  #[cfg(test)]
  pub(crate) fn clock(&self) -> fairlane::ManualClock {
    self.clock.clone()
  }

  /// Holds `resident` out of selection while preserving its wakes.
  #[cfg(test)]
  pub(crate) fn hold(&self, resident: Member) {
    self.core.hold(resident);
  }

  /// Releases a hold on `resident`, allowing it to be chosen again.
  #[cfg(test)]
  pub(crate) fn let_run(&self, resident: Member) {
    self.core.let_run(resident);
  }

  /// Marks this stepper as handed over to a team, and returns its core and manual clock.
  ///
  /// # Panics
  ///
  /// Where this stepper was handed to [`Parts::with_stepper`](crate::Parts::with_stepper) before.
  pub(crate) fn hand_over(&self) -> (Arc<Core>, fairlane::ManualClock) {
    let already_handed = {
      let mut state = lock(&self.core.state);
      mem::replace(&mut state.handed, true)
    };
    assert!(
      !already_handed,
      "a stepper belongs to one team, and was handed over before"
    );
    (Arc::clone(&self.core), self.clock.clone())
  }

  /// Creates a new closed [`Gate`](crate::test_util::Gate) bound to this stepper: a stepped
  /// member of its team that calls [`Gate::wait`](crate::test_util::Gate::wait) gives its run
  /// token back until the gate opens and the member is chosen again.
  pub fn gate(&self) -> crate::test_util::Gate {
    crate::test_util::Gate::with_stepped(Some(self.core.gate()))
  }

  /// Releases the underlying core immediately so every parked or gated resident unblocks.
  #[cfg(test)]
  pub(crate) fn release(&self) {
    self.core.release();
  }
}

impl Drop for Stepper {
  fn drop(&mut self) {
    self.core.release();
    self.task.abort();
  }
}

#[cfg(test)]
mod tests;
