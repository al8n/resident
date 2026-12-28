#![allow(dead_code, reason = "std and loom synchronization shims")]
//! The locks, the atomics and the thread park that a member shares with its supervisor: std's, or
//! loom's under `cfg(loom)`. Everything that loom must see goes through here.

#[cfg(not(loom))]
pub(crate) use std::sync::{
  Arc, Mutex, MutexGuard,
  atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[cfg(loom)]
pub(crate) use loom::sync::{
  Arc, Mutex, MutexGuard,
  atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

/// Locks `mutex`, reading through a poison: no code of a caller's runs under a lock of the crate's.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  #[cfg(all(test, not(loom)))]
  LOCKS.with(|locks| locks.set(locks.get() + 1));
  mutex
    .lock()
    .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(all(test, not(loom)))]
std::thread_local! {
  /// How many locks of the crate's own this thread took: what a law of the cost counts.
  static LOCKS: core::cell::Cell<u64> = const { core::cell::Cell::new(0) };
}

/// How many locks of the crate's own this thread took so far.
#[cfg(all(test, not(loom)))]
pub(crate) fn locks_taken() -> u64 {
  LOCKS.with(core::cell::Cell::get)
}

/// A thread's handle, the handle of the thread that calls, and its park: std's own.
#[cfg(not(loom))]
pub(crate) mod thread {
  /// A thread's handle: its id, and the door that makes its token available.
  pub(crate) type Thread = std::thread::Thread;

  /// The handle of the thread that calls.
  pub(crate) fn current() -> Thread {
    std::thread::current()
  }

  /// Blocks the thread that calls until its token is made available, and takes the token. It may
  /// also return with none.
  pub(crate) fn park() {
    std::thread::park();
  }
}

/// A thread's handle, the handle of the thread that calls, and its park, under loom: a park waits
/// on a `Notify` of the thread's own, and an unpark notifies it.
///
/// loom 0.7's own unpark makes a thread runnable whatever it waits for, also where it waits for a
/// loom `Mutex` that another thread still holds, and that thread then fails loom's own assertion
/// that the lock is free. std's unpark leaves a wait for a lock alone. A `Notify` ends a wait on
/// itself alone, so a park through it keeps std's meaning, and loom sees every park and unpark.
#[cfg(loom)]
pub(crate) mod thread {
  use std::sync::Arc;

  use loom::{sync::Notify, thread::ThreadId};

  loom::thread_local! {
    /// The calling thread's own token: a park waits on it, and an unpark of the thread notifies it.
    static TOKEN: Arc<Notify> = Arc::new(Notify::new());
  }

  /// A thread's handle: its id, and its token.
  #[derive(Clone)]
  pub(crate) struct Thread {
    id: ThreadId,
    token: Arc<Notify>,
  }

  impl Thread {
    /// The thread's id.
    pub(crate) fn id(&self) -> ThreadId {
      self.id
    }

    /// Makes the thread's token available: the park it stands in returns, or its next one does.
    pub(crate) fn unpark(&self) {
      self.token.notify();
    }
  }

  /// The handle of the thread that calls.
  pub(crate) fn current() -> Thread {
    Thread {
      id: loom::thread::current().id(),
      token: TOKEN.with(Arc::clone),
    }
  }

  /// Blocks the thread that calls until its token is made available, and takes the token. It may
  /// also return with none.
  pub(crate) fn park() {
    let token = TOKEN.with(Arc::clone);
    token.wait();
  }
}
