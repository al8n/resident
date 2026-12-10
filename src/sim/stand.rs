//! What stands in for the member's words and its signals, the team's clock, its observer and its
//! flusher's flag: each a plain value of the `Sim`'s, with the doors and the rules of the thing it
//! stands for.

use core::mem;
use std::{
  sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, AtomicU64, Ordering},
  },
  task::{Wake, Waker},
};

use fairlane::{Clock, Moment};

use crate::{
  Activity, Event, Observer,
  heartbeat::{Reading, Run},
  ledger::Stage,
};

/// A write met the fence's mark, and wrote nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Fenced;

/// A generation's heartbeat: a reading, and the fence's mark.
#[derive(Debug)]
pub(super) struct Heartbeat {
  reading: Reading,
  mark: bool,
}

impl Heartbeat {
  /// The word a build starts with.
  pub(super) const fn new() -> Self {
    Self {
      reading: Reading::BUILD,
      mark: false,
    }
  }

  /// Moves the count.
  pub(super) const fn progress(&mut self) -> Result<(), Fenced> {
    if self.mark {
      return Err(Fenced);
    }
    self.reading.count += 1;
    Ok(())
  }

  /// Writes what the member is doing, with the count moved.
  pub(super) const fn set(
    &mut self,
    activity: Activity,
    stage: Option<Stage>,
    call: bool,
    door: bool,
  ) -> Result<(), Fenced> {
    if self.mark {
      return Err(Fenced);
    }
    self.reading = Reading {
      activity,
      stage,
      call,
      door,
      count: self.reading.count + 1,
    };
    Ok(())
  }

  /// Sets the mark where the word reads `from` and has none. Answers whether it did.
  pub(super) fn fence(&mut self, from: Reading) -> bool {
    if self.mark || self.reading != from {
      return false;
    }
    self.mark = true;
    true
  }

  /// What the word reads.
  pub(super) const fn read(&self) -> Reading {
    self.reading
  }

  /// Whether the mark is set.
  pub(super) const fn is_fenced(&self) -> bool {
    self.mark
  }
}

/// A generation's run word, which its waker writes too.
#[derive(Debug, Default)]
pub(super) struct RunWord {
  woken: AtomicBool,
  in_poll: AtomicBool,
  polls: AtomicU64,
  /// How often it was woken: where a frozen member's silence begins.
  wakes: AtomicU64,
}

impl RunWord {
  /// A poll begins: the woken mark is cleared, and the count moves.
  pub(super) fn enter(&self) {
    self.woken.store(false, Ordering::SeqCst);
    self.in_poll.store(true, Ordering::SeqCst);
    self.polls.fetch_add(1, Ordering::SeqCst);
  }

  /// The poll ends; the woken mark stays as it is.
  pub(super) fn leave(&self) {
    self.in_poll.store(false, Ordering::SeqCst);
  }

  /// The member is woken.
  pub(super) fn wake(&self) {
    self.woken.store(true, Ordering::SeqCst);
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }

  /// How often the member was woken.
  pub(super) fn wakes(&self) -> u64 {
    self.wakes.load(Ordering::SeqCst)
  }

  /// What the word reads.
  pub(super) fn read(&self) -> Run {
    Run {
      woken: self.woken.load(Ordering::SeqCst),
      in_poll: self.in_poll.load(Ordering::SeqCst),
      polls: self.polls.load(Ordering::SeqCst),
    }
  }
}

/// A generation's waker: woken, it calls that generation's `wake()`, and nothing else.
pub(super) struct MemberWaker(Arc<RunWord>);

impl MemberWaker {
  /// The waker of the generation whose run word is `run`.
  pub(super) fn waker(run: &Arc<RunWord>) -> Waker {
    Waker::from(Arc::new(Self(Arc::clone(run))))
  }
}

impl Wake for MemberWaker {
  fn wake(self: Arc<Self>) {
    self.0.wake();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.wake();
  }
}

/// A generation's stop signal: a flag, which wakes its member when it is raised.
pub(super) struct StopSignal {
  raised: AtomicBool,
  member: Waker,
}

impl StopSignal {
  /// The stop signal of the member that `member` wakes.
  pub(super) const fn new(member: Waker) -> Self {
    Self {
      raised: AtomicBool::new(false),
      member,
    }
  }

  /// Raises the flag, and wakes the member.
  pub(super) fn raise(&self) {
    self.raised.store(true, Ordering::SeqCst);
    self.member.wake_by_ref();
  }

  /// Whether the flag is raised.
  pub(super) fn is_raised(&self) -> bool {
    self.raised.load(Ordering::SeqCst)
  }
}

/// The `Sim`'s clock, which the channel's policy reads: the `Sim`'s `now`.
#[derive(Debug, Clone, Default)]
pub(super) struct SimClock(Arc<AtomicU64>);

impl SimClock {
  /// The clock reads `now` from here on.
  pub(super) fn set(&self, now: Moment) {
    self.0.store(now.as_nanos(), Ordering::SeqCst);
  }
}

impl Clock for SimClock {
  fn now(&self) -> Moment {
    Moment::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// The `Sim`'s observer: it keeps every event it hears, in order.
#[derive(Debug, Default)]
pub(super) struct Heard(Mutex<Vec<Event>>);

impl Heard {
  /// Takes out what it heard since the last take.
  pub(super) fn take(&self) -> Vec<Event> {
    mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
  }
}

impl Observer for Heard {
  fn observe(&self, event: &Event) {
    self
      .0
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .push(event.clone());
  }
}

/// The flusher's flag, with its run word.
#[derive(Debug, Default)]
pub(super) struct FlusherFlag {
  raised: AtomicBool,
  pub(super) run: RunWord,
}

impl FlusherFlag {
  /// Raises the flag: the flusher is woken.
  pub(super) fn raise(&self) {
    self.raised.store(true, Ordering::SeqCst);
    self.run.wake();
  }

  /// Clears the flag, and answers whether it was raised.
  pub(super) fn take(&self) -> bool {
    self.raised.swap(false, Ordering::SeqCst)
  }

  /// Whether the flag is raised.
  pub(super) fn is_raised(&self) -> bool {
    self.raised.load(Ordering::SeqCst)
  }
}

/// The flusher's waker: woken, it raises the flusher's flag.
pub(super) struct FlusherWaker(Arc<FlusherFlag>);

impl FlusherWaker {
  /// The waker that raises `flag`.
  pub(super) fn waker(flag: &Arc<FlusherFlag>) -> Waker {
    Waker::from(Arc::new(Self(Arc::clone(flag))))
  }
}

impl Wake for FlusherWaker {
  fn wake(self: Arc<Self>) {
    self.0.raise();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.raise();
  }
}
