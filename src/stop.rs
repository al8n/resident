#![allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
//! A member's stop signal: the flag that ends its waits at an aborting stop, and the wakers of its
//! body's own waits for that flag.

use core::{
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use crate::{
  CallbackKind,
  cell::clone_waker,
  claim::{let_go, wake_caught},
  heartbeat::Heartbeat,
  held::Held,
  member::Caught,
  sync::{AtomicBool, Mutex, Ordering, lock},
};

/// A member's stop signal: one flag, which the supervisor's driver raises once, and the member's
/// waker.
///
/// [`raise`](Self::raise) sets the flag, and THEN wakes the member: a wake that runs the member
/// is followed by a reading that finds the flag raised. The member reads it before every take,
/// after each poll of a wait that answers `Pending`, and, in its wait for its enlistment, wherever
/// it finds its cell empty. Its ordering is `SeqCst`.
///
/// A body waits for the flag with wakers of its own, since what it holds beside that wait may poll
/// only what was woken. Each wait's waker goes in, and THEN the wait reads the flag; a raise sets
/// the flag, and THEN takes every waker. Both take the wakers' lock: so either the raise finds the
/// waker, or the wait reads the flag raised. No other lock is taken under it, and no waker is
/// cloned, woken or dropped there.
pub(crate) struct StopSignal {
  raised: AtomicBool,
  member: Waker,
  waits: Mutex<Waits>,
}

/// The wakers of a body's waits for the flag, each under its wait's own number.
#[derive(Default)]
struct Waits {
  /// The number of the next wait that is polled for the first time.
  next: u64,
  wakers: Vec<(u64, Held<Waker>)>,
}

impl StopSignal {
  /// The stop signal of the member that `member` wakes, not raised. It is no `const fn`: loom's
  /// atomics have no `const` constructor.
  pub(crate) fn new(member: Waker) -> Self {
    Self {
      raised: AtomicBool::new(false),
      member,
      waits: Mutex::new(Waits::default()),
    }
  }

  /// Raises the flag; then takes every waker of a wait; and then, with no lock held, wakes the
  /// member and each wait, and lets the waits' wakers go after the last wake. Each is under a
  /// catch: a task's waker wakes its runtime's, and what a wake, or a waker's drop, panicked with
  /// goes into `caught`, as a `Waker`.
  pub(crate) fn raise(&self, caught: &mut Vec<Caught>) {
    self.raised.store(true, Ordering::SeqCst);
    let waits = mem::take(&mut lock(&self.waits).wakers);
    wake_caught(&self.member, caught);
    for waker in waits.iter().filter_map(|(_, waker)| waker.get()) {
      wake_caught(waker, caught);
    }
    for waker in waits
      .into_iter()
      .filter_map(|(_, waker)| waker.into_inner())
    {
      let_go(waker, CallbackKind::Waker, caught);
    }
  }

  /// Whether the flag is raised.
  pub(crate) fn is_raised(&self) -> bool {
    self.raised.load(Ordering::SeqCst)
  }

  /// One poll, with `waker`, of a wait for the flag: the waker goes in, in the place of the one
  /// that this wait's last poll left, and THEN the flag is read. It answers whether the flag is
  /// raised.
  ///
  /// `number` is the wait's own, and is given at its first poll. Whoever ends the wait hands it to
  /// [`leave`](Self::leave). A clone of `waker` that panics goes on through this poll, with nothing
  /// changed.
  pub(crate) fn wait(&self, number: &mut Option<u64>, waker: &Waker) -> bool {
    let fresh = Held::new(clone_waker(waker));
    let gone = {
      let mut waits = lock(&self.waits);
      let number = *number.get_or_insert_with(|| waits.number());
      waits.put(number, fresh)
    };
    drop(gone);
    self.is_raised()
  }

  /// The wait `number` is over, or was let go: its waker goes, once the lock is let go. It never
  /// unwinds.
  pub(crate) fn leave(&self, number: u64) {
    let gone = lock(&self.waits).take(number);
    drop(gone);
  }
}

impl Waits {
  /// A number that no other wait of this signal has.
  const fn number(&mut self) -> u64 {
    let number = self.next;
    self.next += 1;
    number
  }

  /// Keeps `fresh` for the wait `number`, where the waker it keeps already is not the same one. It
  /// answers what goes, for its caller to drop once the lock is let go.
  fn put(&mut self, number: u64, fresh: Held<Waker>) -> Option<Held<Waker>> {
    let Some((_, kept)) = self.wakers.iter_mut().find(|(at, _)| *at == number) else {
      self.wakers.push((number, fresh));
      return None;
    };
    let same =
      matches!((kept.get(), fresh.get()), (Some(kept), Some(fresh)) if kept.will_wake(fresh));
    Some(if same {
      fresh
    } else {
      mem::replace(kept, fresh)
    })
  }

  /// Takes the waker of the wait `number` out, where a raise has not taken it.
  fn take(&mut self, number: u64) -> Option<Held<Waker>> {
    let at = self.wakers.iter().position(|(at, _)| *at == number)?;
    Some(self.wakers.swap_remove(at).1)
  }
}

/// What tells a body that its member is to end: its stop signal, and the fence in its heartbeat.
#[derive(Clone, Copy)]
pub(crate) struct Ends<'t> {
  stop: &'t StopSignal,
  heartbeat: &'t Heartbeat,
}

impl<'t> Ends<'t> {
  pub(crate) const fn new(stop: &'t StopSignal, heartbeat: &'t Heartbeat) -> Self {
    Self { stop, heartbeat }
  }

  /// Whether an aborting stop has begun, or the member's heartbeat holds the fence's mark.
  pub(crate) fn is_stopping(&self) -> bool {
    self.stop.is_raised() || self.heartbeat.is_fenced()
  }

  /// A wait for the first moment at which [`is_stopping`](Self::is_stopping) reads true. The fence
  /// wakes no such wait: whoever fences a task cancels it.
  pub(crate) const fn wait(self) -> Wait<'t> {
    Wait {
      ends: self,
      number: None,
    }
  }
}

/// A body's wait for its member's end. It answers again at once where it is polled again after it
/// answered.
pub(crate) struct Wait<'t> {
  ends: Ends<'t>,
  /// The wait's number in the stop signal, from its first poll on.
  number: Option<u64>,
}

impl Future for Wait<'_> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let wait = &mut *self;
    if wait.ends.stop.wait(&mut wait.number, cx.waker()) || wait.ends.heartbeat.is_fenced() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

impl Drop for Wait<'_> {
  /// Never unwinds: its waker goes under a catch.
  fn drop(&mut self) {
    if let Some(number) = self.number.take() {
      self.ends.stop.leave(number);
    }
  }
}

#[cfg(test)]
mod tests;
