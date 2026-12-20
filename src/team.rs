//! What a team's members and its phase read, why a team's launch was refused, and the team's own
//! count of finished streams.

use core::{fmt, time::Duration};

use smol_bytes::Utf8Bytes;

use crate::{
  Limit, MemberIndex,
  sync::{AtomicUsize, Ordering},
};

/// A team's launch, refused: its cause keeps the build's error typed.
#[derive(Debug)]
pub struct Unstaffed<E> {
  cause: LaunchFailure<E>,
}

impl<E> Unstaffed<E> {
  /// Why the launch was refused.
  pub const fn cause(&self) -> &LaunchFailure<E> {
    &self.cause
  }

  /// The launch, refused for `cause`.
  #[allow(dead_code, reason = "used from step 2")]
  pub(crate) const fn new(cause: LaunchFailure<E>) -> Self {
    Self { cause }
  }
}

impl<E: fmt::Display> fmt::Display for Unstaffed<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "the launch was refused: {}", self.cause)
  }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for Unstaffed<E> {}

/// Why a launch was refused: one member's build, or the team's own queue.
#[derive(Debug)]
#[non_exhaustive]
pub enum LaunchFailure<E> {
  /// The lowest member whose first state did not stand, and why.
  Member(MemberFailure<E>),
  /// The team's queue could not be made: its capacity cannot be laid out for the real item, or
  /// allocated. No member was started. It names no lane: what `fairlane` names there is one of the
  /// team's own bands, or a table that spans every lane.
  Queue,
}

impl<E: fmt::Display> fmt::Display for LaunchFailure<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Member(failure) => fmt::Display::fmt(failure, f),
      Self::Queue => f.write_str("the team's queue could not be made"),
    }
  }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for LaunchFailure<E> {}

/// One member's failed first build: which member, and why.
#[derive(Debug)]
pub struct MemberFailure<E> {
  member: MemberIndex,
  cause: BuildFailure<E>,
}

impl<E> MemberFailure<E> {
  /// The member whose first state did not stand.
  pub const fn member(&self) -> MemberIndex {
    self.member
  }

  /// Why its build failed.
  pub const fn cause(&self) -> &BuildFailure<E> {
    &self.cause
  }

  /// The first build of `member`, failed for `cause`.
  #[allow(dead_code, reason = "used from step 2")]
  pub(crate) const fn new(member: MemberIndex, cause: BuildFailure<E>) -> Self {
    Self { member, cause }
  }
}

impl<E: fmt::Display> fmt::Display for MemberFailure<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "member {}'s first build failed: {}",
      self.member, self.cause
    )
  }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for MemberFailure<E> {}

/// Why one build of one member failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum BuildFailure<E> {
  /// The build said no.
  Refused(E),
  /// The build panicked: the panic's own message.
  Panicked(Utf8Bytes),
  /// The system gave no thread.
  Thread(std::io::Error),
  /// The build ran past the team's build timeout, which it carries.
  TimedOut(Duration),
}

impl<E: fmt::Display> fmt::Display for BuildFailure<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Refused(error) => write!(f, "the build said no: {error}"),
      Self::Panicked(message) => write!(f, "the build panicked: {message}"),
      Self::Thread(error) => write!(f, "the system gave no thread: {error}"),
      Self::TimedOut(timeout) => write!(
        f,
        "the build ran past the build timeout of {}",
        Limit::After(*timeout)
      ),
    }
  }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for BuildFailure<E> {}

/// Where one member stands in its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum MemberState {
  /// A thread or a task is building its state.
  Building,
  /// Its state stands, and it takes work: it is in service.
  Serving,
  /// It waits for its rebuild.
  Backoff,
  /// A task was told to stop at its stall timeout or its build timeout, and has not yet.
  Cancelling,
  /// A thread silent past its stall timeout or its build timeout, or a task that did not yield
  /// once it was cancelled: nothing is built in its place until it ends.
  OutOfService,
  /// It will not be built again in this process.
  Retired,
  /// The team is stopping, and it is on its way out.
  Leaving,
  /// It ended as it was told.
  Exited,
  /// A thread was left behind: it did not end within a stop's grace, or it was still in its
  /// build when the launch or the stop finished.
  Detached,
}

/// Where the team stands in its lifecycle.
///
/// A team whose downstream panicked as many times in a row as the restart limit dies with its
/// members still standing: it moves through [`Phase::Aborting`] to [`Phase::Stopped`] without
/// passing through [`Phase::Dead`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Phase {
  /// Its first states are being built: nothing is believed yet.
  Launching,
  /// It takes work.
  Running,
  /// It serves what is queued, and takes nothing new.
  Graceful,
  /// It lets go of what is queued, and waits a grace for the turns in flight.
  Aborting,
  /// No member is in service, and none is coming.
  Dead,
  /// It has finished.
  Stopped,
}

/// What a member is doing, as its last sample read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Activity {
  /// It waits for work.
  Idle,
  /// It runs: a build, a call into the body, or the team's own work around a call.
  Working,
  /// It waits on its downstream.
  Emitting,
  /// It waits on another team, for a request's reply.
  Requesting,
}

/// How many streams' `finish` hooks have returned, for the whole team: a member adds to it after
/// each hook, and the team's driver reads it once, where it makes the stop's report.
#[allow(dead_code, reason = "driven from step 2")]
pub(crate) struct Finished(AtomicUsize);

#[allow(dead_code, reason = "driven from step 2")]
impl Finished {
  /// No hook has returned yet. It is no `const fn`: loom's atomics have no `const` constructor.
  pub(crate) fn new() -> Self {
    Self(AtomicUsize::new(0))
  }

  /// One more hook returned. The count saturates: at its largest, it stays there.
  pub(crate) fn add(&self) {
    self.0.update(Ordering::AcqRel, Ordering::Acquire, |count| {
      count.saturating_add(1)
    });
  }

  /// How many hooks have returned.
  pub(crate) fn read(&self) -> usize {
    self.0.load(Ordering::Acquire)
  }
}

impl Default for Finished {
  fn default() -> Self {
    Self::new()
  }
}

#[cfg(test)]
mod tests;
