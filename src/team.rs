//! What a team's members and its phase read, why a team's launch was refused, and the team's own
//! count of finished streams.

use core::{fmt, time::Duration};

use futures_channel::oneshot;
use packvec::Utf8Bytes;

use crate::{
  Effective, Generation, Limit, Loss, MemberIndex, OutcomeKind, Service, ServiceRequests,
  ShutdownReport, Stopping,
  driver::{PublishedMember, Raised, Record},
  held::Held,
  quarantine::Quarantine,
  requests::ServiceCellBuilder,
  supervisor::Change,
  sync::{Arc, AtomicUsize, Ordering},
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
  pub(crate) const fn new(cause: LaunchFailure<E>) -> Self {
    Self { cause }
  }

  pub(crate) fn into_cause(self) -> LaunchFailure<E> {
    self.cause
  }
}

impl<E: fmt::Display> fmt::Display for Unstaffed<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "the launch was refused: {}", self.cause)
  }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for Unstaffed<E> {}

/// Why a launch was refused: one member's build, or the team's own queue.
#[derive(Debug, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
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
  pub(crate) const fn new(member: MemberIndex, cause: BuildFailure<E>) -> Self {
    Self { member, cause }
  }

  pub(crate) fn into_cause(self) -> BuildFailure<E> {
    self.cause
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
#[derive(Debug, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none)]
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
pub(crate) struct Finished(AtomicUsize);

impl Finished {
  /// No hook has returned yet. It is no `const fn`: loom's atomics have no `const` constructor.
  pub(crate) fn new() -> Self {
    Self(AtomicUsize::new(0))
  }

  /// One more hook returned. The count saturates: at its largest, it stays there.
  #[allow(dead_code, reason = "called by the graceful-stop finish hook")]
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

/// How many claims were settled with each outcome, for the whole team: whoever settles one adds to
/// it just before the claim's `settle` is called, and the team's driver reads it once, where it
/// makes the stop's report.
pub(crate) struct Tally([AtomicUsize; OutcomeKind::COUNT]);

impl Tally {
  /// No claim was settled yet. It is no `const fn`, as [`Finished::new`] is none.
  pub(crate) fn new() -> Self {
    Self(core::array::from_fn(|_| AtomicUsize::new(0)))
  }

  /// One claim more is settled with `kind`. Its count saturates: at its largest, it stays there.
  pub(crate) fn add(&self, kind: OutcomeKind) {
    self.0[kind.index()].update(Ordering::AcqRel, Ordering::Acquire, |count| {
      count.saturating_add(1)
    });
  }

  /// How many claims were settled with each outcome, each at its kind's index.
  pub(crate) fn read(&self) -> [usize; OutcomeKind::COUNT] {
    core::array::from_fn(|at| self.0[at].load(Ordering::Acquire))
  }
}

impl Default for Tally {
  fn default() -> Self {
    Self::new()
  }
}

/// Stream-table readings for a team snapshot (all zeroes in a pooled team).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StreamReadings {
  pub(crate) open: usize,
  pub(crate) unassigned: usize,
  pub(crate) tombstones: usize,
  pub(crate) tracked_keys: usize,
  pub(crate) preparable: usize,
  pub(crate) prepared: usize,
}

/// One lane's readings taken from the team's channel snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LaneReading {
  pub(crate) name: &'static str,
  pub(crate) index: usize,
  pub(crate) queued: usize,
  pub(crate) reserved: usize,
  pub(crate) remaining: usize,
  pub(crate) senders_waiting: usize,
}

/// Snapshot readings returned by a team kind's [`ChannelSnapshot`] view.
pub(crate) struct ChannelReadings {
  pub(crate) suspects: usize,
  pub(crate) lanes: Vec<LaneReading>,
  pub(crate) streams: StreamReadings,
}

/// Type-erased read-only snapshot view over the team's channel.
pub(crate) trait ChannelSnapshot: Send + Sync {
  /// Returns the channel's suspects count, per-lane readings, and stream-table readings.
  fn snapshot(&self) -> ChannelReadings;
}

/// The three parts a team's constructor needs beside its resolved options: how each member's state
/// is built, where its outputs go, and who observes its events, together with any services handed
/// in through [`with_service`](Self::with_service).
///
/// Parts that no team took are let go in the order a team lets them go, the downstream first and
/// the observer last, each under a catch: so are those of a launch that was refused its queue, or
/// whose future was never polled. A panic there has nobody to tell, and is disposed of.
///
/// All three are [caller code](crate#caller-code), and so are their drops.
pub struct Parts<B, D, Obs> {
  // Declared in the order they are let go.
  pub(crate) downstream: Held<D>,
  pub(crate) build: Held<B>,
  pub(crate) observer: Held<Obs>,
  pub(crate) services: ServiceCellBuilder,
  #[cfg(feature = "test-util")]
  pub(crate) clock: Option<fairlane::ManualClock>,
  #[cfg(all(feature = "test-util", not(loom)))]
  pub(crate) stepper: Option<std::sync::Arc<crate::stepper::Core>>,
  #[cfg(feature = "replay")]
  pub(crate) tape: Option<crate::replay::Tape>,
}

impl<B, D, Obs> Parts<B, D, Obs> {
  /// Bundles `build`, `downstream`, and `observer` for a team constructor.
  pub const fn new(build: B, downstream: D, observer: Obs) -> Self {
    Self {
      downstream: Held::new(downstream),
      build: Held::new(build),
      observer: Held::new(observer),
      services: ServiceCellBuilder::new(),
      #[cfg(feature = "test-util")]
      clock: None,
      #[cfg(all(feature = "test-util", not(loom)))]
      stepper: None,
      #[cfg(feature = "replay")]
      tape: None,
    }
  }

  /// Hands the team its way to service `K`.
  ///
  /// Declaring the same service key `K` twice keeps the later handle. The earlier one is dropped
  /// here, on the caller's own thread, and what that drop panics with is disposed of: so a service
  /// team whose last handle it was sees its end of input whether or not this team is launched.
  ///
  /// Keep no spare clone of `requests` outside the caller teams that use this service: every live
  /// clone keeps the service team from seeing end of input when its callers stop.
  #[must_use]
  pub fn with_service<K: Service>(mut self, service: K, requests: ServiceRequests<K>) -> Self
  where
    K::Request: Send + 'static,
    K::Response: Send + 'static,
    K::Error: Send + 'static,
    K::Fault: Send + Sync + 'static,
  {
    let _ = service;
    drop(self.services.insert::<K>(requests));
    self
  }

  /// Hands a manual clock to the team's lane policy.
  #[cfg(feature = "test-util")]
  #[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
  #[must_use]
  pub fn with_clock(mut self, clock: fairlane::ManualClock) -> Self {
    self.clock = Some(clock);
    self
  }

  /// Hands `stepper`'s deterministic schedule and its manual clock to the team.
  ///
  /// A stepper belongs to one team alone: a test of two teams installs two steppers on its one
  /// runtime.
  ///
  /// # Panics
  ///
  /// Where `stepper` was handed over to [`with_stepper`](Self::with_stepper) before.
  #[cfg(all(feature = "test-util", not(loom)))]
  #[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
  #[must_use]
  pub fn with_stepper(mut self, stepper: &crate::test_util::Stepper) -> Self {
    let (core, clock) = stepper.hand_over();
    self.clock = Some(clock);
    self.stepper = Some(core);
    self
  }

  /// Hands a stepper core directly, for crate-internal wiring tests that drive `Core::step` by
  /// hand.
  #[cfg(all(test, feature = "test-util", not(loom)))]
  #[must_use]
  pub(crate) fn with_stepper_core(mut self, stepper: std::sync::Arc<crate::stepper::Core>) -> Self {
    self.stepper = Some(stepper);
    self
  }

  /// Hands `tape` to the team's supervisor, which records its launch and every input it is told.
  ///
  /// Hand in a clone and keep the other handle so the tape outlives the team. A tape belongs to
  /// one team alone.
  ///
  /// # Panics
  ///
  /// Panics on the caller's thread if `tape` was already handed to a team through `with_tape`, or
  /// was read from a document through [`Deserialize`](serde::Deserialize).
  #[cfg(feature = "replay")]
  #[cfg_attr(docsrs, doc(cfg(feature = "replay")))]
  #[must_use]
  pub fn with_tape(mut self, tape: crate::replay::Tape) -> Self {
    tape.hand_over();
    self.tape = Some(tape);
    self
  }
}

impl<B, D, Obs> fmt::Debug for Parts<B, D, Obs> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Parts").finish_non_exhaustive()
  }
}

/// A team that stands, and the way into it.
#[derive(Debug, vitrina::View)]
#[view(view = none, new(vis = pub(crate)), get(by = ref, const))]
pub struct Staffed<In> {
  /// Handle to the running team: snapshots, live options, and shutdown.
  team: Team,
  /// Producer handle through which items enter the team.
  producer: In,
}

impl<In> Staffed<In> {
  /// The team, and the way into it.
  pub fn into_parts(self) -> (Team, In) {
    (self.team, self.producer)
  }
}

/// How long a graceful stop may wait for queued work before becoming an aborting stop, and the
/// grace that it then has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Deadline(Option<(Duration, Grace)>);

impl Deadline {
  /// A graceful stop that becomes an aborting stop after `duration`. It has no grace then, unless
  /// [`with_grace`](Self::with_grace) gives it one.
  pub const fn after(duration: Duration) -> Self {
    Self(Some((duration, Grace::after(Duration::ZERO))))
  }

  /// A graceful stop with no deadline: it serves everything queued until done.
  pub const fn unlimited() -> Self {
    Self(None)
  }

  /// The same deadline, with `grace` for the aborting stop that begins there.
  ///
  /// At the deadline what is still queued is let go, and every member is told that the team stops.
  /// With no grace, a member that has not left yet is taken out in that moment: a task is
  /// cancelled where it awaits, and a thread is left behind. With one, it has that long to return:
  /// its body reads `is_stopping`; a wait for room below ends, and gives its item up; what the body
  /// answers of any other item is kept. The stop ends as soon as every member has returned.
  ///
  /// The grace is the members' own: the team's last flush is not waited for once the deadline has
  /// passed. Beside [`unlimited`](Self::unlimited) a grace says nothing.
  ///
  /// ```
  /// use core::time::Duration;
  ///
  /// use resident::{Deadline, Grace, Shutdown};
  ///
  /// // Thirty seconds for what is queued, and then five for the calls that still run.
  /// let how = Shutdown::Graceful(
  ///   Deadline::after(Duration::from_secs(30)).with_grace(Grace::after(Duration::from_secs(5))),
  /// );
  /// # let _ = how;
  /// ```
  #[must_use]
  pub const fn with_grace(self, grace: Grace) -> Self {
    match self.0 {
      Some((duration, _)) => Self(Some((duration, grace))),
      None => self,
    }
  }
}

/// How long an aborting stop waits for turns in flight before reclaiming and leaving behind any
/// thread that has not returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Grace(Duration);

impl Grace {
  /// An aborting stop that waits up to `duration` for turns in flight. A duration of zero waits
  /// for no grace at all.
  pub const fn after(duration: Duration) -> Self {
    Self(duration)
  }

  /// The grace as the supervisor reads it: `None` for a duration of zero.
  const fn limit(self) -> Option<Duration> {
    if self.0.is_zero() { None } else { Some(self.0) }
  }
}

/// How to stop a team through [`Team::shutdown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Shutdown {
  /// Serve what is queued first, refusing new items, up to the given [`Deadline`]. There it
  /// becomes an aborting stop, with the grace that the deadline was given, or with none.
  Graceful(Deadline),
  /// Refuse new items, sweep what is queued, signal members, and wait up to the given [`Grace`].
  Abort(Grace),
}

/// One lane's queue readings in a [`Snapshot`].
///
/// Each reading is `fairlane`'s own reading, exact for its own counter at its own instant; queued
/// and reserved counts are estimates while the lane is active.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneSnapshot {
  name: &'static str,
  index: usize,
  queued: usize,
  reserved: usize,
  remaining: usize,
  senders_waiting: usize,
}

impl LaneSnapshot {
  /// The lane's name (`fairlane::Lane::as_str`).
  pub const fn name(&self) -> &'static str {
    self.name
  }

  /// The lane's index in the caller's vocabulary (`fairlane::Lane::index`).
  pub const fn index(&self) -> usize {
    self.index
  }

  /// Items committed to this lane and not yet received.
  pub const fn queued(&self) -> usize {
    self.queued
  }

  /// Capacity held in this lane by permits and granted reserves not yet resumed.
  pub const fn reserved(&self) -> usize {
    self.reserved
  }

  /// Unused capacity in this lane.
  pub const fn remaining(&self) -> usize {
    self.remaining
  }

  /// Number of reserves waiting for capacity in this lane.
  pub const fn senders_waiting(&self) -> usize {
    self.senders_waiting
  }
}

/// One member's readings in a [`Snapshot`].
///
/// A member's activity, its silence, and its busy share are as its last sample read them: up to
/// one sample period old. The busy share is an estimate: the fraction of samples that found the
/// member `Working`.
#[derive(Debug, Clone)]
pub struct MemberSnapshot {
  state: MemberState,
  generation: Generation,
  turns: u64,
  items: u64,
  losses: u64,
  consecutive_losses: u32,
  in_hand: usize,
  activity: Activity,
  since: Duration,
  turn_for: Duration,
  busy_share: f64,
  last_loss: Option<Loss>,
  woken_for: Option<Duration>,
  in_poll_for: Option<Duration>,
}

impl MemberSnapshot {
  /// Where this member stands in its lifecycle.
  pub const fn state(&self) -> MemberState {
    self.state
  }

  /// Which generation of this member is current (0 at launch, +1 per rebuild).
  pub const fn generation(&self) -> Generation {
    self.generation
  }

  /// Cumulative number of turns this member has begun; in a pipelined team each stage of an item
  /// is a turn.
  pub const fn turns(&self) -> u64 {
    self.turns
  }

  /// Cumulative number of items this member has taken into its turns; in a pipelined team each
  /// stage of an item is a turn.
  pub const fn items(&self) -> u64 {
    self.items
  }

  /// Total losses this member has suffered across its lifetime.
  pub const fn losses(&self) -> u64 {
    self.losses
  }

  /// Consecutive losses counted toward the restart limit.
  pub const fn consecutive_losses(&self) -> u32 {
    self.consecutive_losses
  }

  /// Items held by this member at its last sample.
  pub const fn in_hand(&self) -> usize {
    self.in_hand
  }

  /// What this member was doing as its last sample read it.
  pub const fn activity(&self) -> Activity {
    self.activity
  }

  /// How long this member has stood in its current activity (from build start while `Building`).
  pub const fn since(&self) -> Duration {
    self.since
  }

  /// How long this member's current turn, or its current [`finish`](crate::Work::finish), has worked,
  /// waits excluded, as last sampled.
  pub const fn turn_for(&self) -> Duration {
    self.turn_for
  }

  /// Estimated fraction of samples that found this member `Working`.
  pub const fn busy_share(&self) -> f64 {
    self.busy_share
  }

  /// The most recent loss suffered by this member, if any.
  pub fn last_loss(&self) -> Option<&Loss> {
    self.last_loss.as_ref()
  }

  /// How long this member stood woken and outside a poll, as last sampled.
  pub const fn woken_for(&self) -> Option<Duration> {
    self.woken_for
  }

  /// How long this member stood inside one poll, as last sampled.
  pub const fn in_poll_for(&self) -> Option<Duration> {
    self.in_poll_for
  }
}

impl From<PublishedMember> for MemberSnapshot {
  fn from(row: PublishedMember) -> Self {
    Self {
      state: row.state,
      generation: row.generation,
      turns: row.turns,
      items: row.items,
      losses: row.losses,
      consecutive_losses: row.consecutive_losses,
      in_hand: row.in_hand,
      activity: row.activity,
      since: row.since,
      turn_for: row.turn_for,
      busy_share: row.busy_share,
      last_loss: row.last_loss,
      woken_for: row.woken_for,
      in_poll_for: row.in_poll_for,
    }
  }
}

/// A reading of a team's state, its members, and its queue lanes.
///
/// A member's activity, its silence, and its busy share are as its last sample read them: up to
/// one sample period old; the busy share is an estimate. A lane's numbers are `fairlane`'s own
/// readings, each exact for its own counter at its own instant.
#[derive(Debug, Clone)]
pub struct Snapshot {
  phase: Phase,
  in_service: usize,
  members: Vec<MemberSnapshot>,
  lanes: Vec<LaneSnapshot>,
  stall_timeout: Effective<Limit>,
  build_timeout: Effective<Limit>,
  open_streams: usize,
  unassigned: usize,
  tombstones: usize,
  tracked_keys: usize,
  preparable: usize,
  prepared: usize,
  quarantined: usize,
  suspects: usize,
}

impl Snapshot {
  /// Where the team stands in its lifecycle.
  pub const fn phase(&self) -> Phase {
    self.phase
  }

  /// How many members are currently in service (`MemberState::Serving`).
  pub const fn in_service(&self) -> usize {
    self.in_service
  }

  /// Per-member readings, ordered by member index.
  pub fn members(&self) -> &[MemberSnapshot] {
    &self.members
  }

  /// Per-lane queue readings, ordered by caller lane index.
  pub fn lanes(&self) -> &[LaneSnapshot] {
    &self.lanes
  }

  /// The effective stall timeout and the tier that wrote it.
  pub const fn stall_timeout(&self) -> Effective<Limit> {
    self.stall_timeout
  }

  /// The effective build timeout and the tier that wrote it.
  pub const fn build_timeout(&self) -> Effective<Limit> {
    self.build_timeout
  }

  /// Number of open streams (`0` in a pooled team).
  pub const fn open_streams(&self) -> usize {
    self.open_streams
  }

  /// Number of unassigned streams (`0` in a pooled team).
  pub const fn unassigned(&self) -> usize {
    self.unassigned
  }

  /// Number of stream tombstones (`0` in a pooled team).
  pub const fn tombstones(&self) -> usize {
    self.tombstones
  }

  /// Number of tracked stream keys (`0` in a pooled team).
  pub const fn tracked_keys(&self) -> usize {
    self.tracked_keys
  }

  /// How many streams ask for a member to prepare an item of theirs (`0` but in a pipelined team).
  /// A stream counts once, however many of its items wait; and it does not while its window is
  /// full.
  pub const fn preparable(&self) -> usize {
    self.preparable
  }

  /// How many items are prepared, and wait for their [`advance`](crate::Pipelined::advance) (`0`
  /// but in a pipelined team). Each stream's part of it is exact at its own instant.
  pub const fn prepared(&self) -> usize {
    self.prepared
  }

  /// Number of quarantined item fingerprints currently remembered by the team.
  pub const fn quarantined(&self) -> usize {
    self.quarantined
  }

  /// Number of suspect items waiting in the suspects band.
  pub const fn suspects(&self) -> usize {
    self.suspects
  }
}

/// Handle for changing a running team's own options.
///
/// A team's own number is read at its next sample: a change written here takes effect at the
/// supervisor's next sample period. This handle is not a producer and does not hold the team's
/// input open.
#[derive(Clone)]
pub struct LiveOptions {
  record: Arc<Record>,
}

impl LiveOptions {
  pub(crate) const fn new(record: Arc<Record>) -> Self {
    Self { record }
  }

  /// Sets the consecutive losses at which a member retires, read at the next sample.
  pub fn set_restart_limit(&self, limit: u32) {
    self.record.changes.write(Change::RestartLimit(limit));
  }

  /// Sets the wait before the second rebuild in a row, read at the next sample.
  pub fn set_backoff(&self, backoff: Duration) {
    self.record.changes.write(Change::Backoff(backoff));
  }

  /// Sets the longest wait before a rebuild, read at the next sample.
  pub fn set_max_backoff(&self, max_backoff: Duration) {
    self.record.changes.write(Change::MaxBackoff(max_backoff));
  }

  /// Sets how long a member may be silent before a stall notice is reported, or disables the
  /// notice with `None`, read at the next sample.
  pub fn set_stall_notice(&self, notice: Option<Duration>) {
    self.record.changes.write(Change::StallNotice(notice));
  }

  /// Writes the live tier's stall timeout, read at the next sample.
  pub fn set_stall_timeout(&self, timeout: Limit) {
    self
      .record
      .changes
      .write(Change::StallTimeout(Some(timeout)));
  }

  /// Clears the live tier's stall timeout so the highest lower tier stands again, read at the
  /// next sample.
  pub fn clear_stall_timeout(&self) {
    self.record.changes.write(Change::StallTimeout(None));
  }

  /// Writes the live tier's build timeout, read at the next sample.
  pub fn set_build_timeout(&self, timeout: Limit) {
    self
      .record
      .changes
      .write(Change::BuildTimeout(Some(timeout)));
  }

  /// Clears the live tier's build timeout so the highest lower tier stands again, read at the
  /// next sample.
  pub fn clear_build_timeout(&self) {
    self.record.changes.write(Change::BuildTimeout(None));
  }
}

impl fmt::Debug for LiveOptions {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("LiveOptions").finish_non_exhaustive()
  }
}

/// Handle to a running team.
///
/// Dropping it detaches the team: the team lives on until its last producer and its last owned
/// permit are gone. A detached team cannot be aborted; it stops only gracefully, by the end of its
/// input.
pub struct Team {
  record: Arc<Record>,
  quarantine: Arc<Quarantine>,
  shutdown: Held<oneshot::Receiver<ShutdownReport>>,
  channel: std::sync::Arc<dyn ChannelSnapshot>,
}

impl Team {
  /// Builds the public handle over a launched team's shared record, quarantine, shutdown receiver,
  /// and channel snapshot view.
  pub(crate) fn new(
    record: Arc<Record>,
    quarantine: Arc<Quarantine>,
    shutdown: oneshot::Receiver<ShutdownReport>,
    channel: std::sync::Arc<dyn ChannelSnapshot>,
  ) -> Self {
    Self {
      record,
      quarantine,
      shutdown: Held::new(shutdown),
      channel,
    }
  }

  /// Takes a [`Snapshot`] of the team's published member rows, quarantine size, and channel lanes.
  ///
  /// Copies the published rows under their lock and reads the channel snapshot afterwards; reads
  /// no member atomics directly. The supervisor publishes its rows once it has dealt with an input:
  /// a snapshot that is read inside [`Observer::observe`](crate::Observer::observe) may not show
  /// that event yet.
  pub fn snapshot(&self) -> Snapshot {
    let published = self.record.published();
    let ChannelReadings {
      suspects,
      lanes: lane_readings,
      streams,
    } = self.channel.snapshot();
    let quarantined = self.quarantine.len();
    let in_service = published
      .members
      .iter()
      .filter(|row| row.state == MemberState::Serving)
      .count();
    let members = published
      .members
      .into_iter()
      .map(MemberSnapshot::from)
      .collect();
    let lanes = lane_readings
      .into_iter()
      .map(|lane| LaneSnapshot {
        name: lane.name,
        index: lane.index,
        queued: lane.queued,
        reserved: lane.reserved,
        remaining: lane.remaining,
        senders_waiting: lane.senders_waiting,
      })
      .collect();
    Snapshot {
      phase: published.phase,
      in_service,
      members,
      lanes,
      stall_timeout: published.stall_timeout,
      build_timeout: published.build_timeout,
      open_streams: streams.open,
      unassigned: streams.unassigned,
      tombstones: streams.tombstones,
      tracked_keys: streams.tracked_keys,
      preparable: streams.preparable,
      prepared: streams.prepared,
      quarantined,
      suspects,
    }
  }

  /// Returns a handle for changing this team's own live options.
  pub fn live(&self) -> LiveOptions {
    LiveOptions::new(Arc::clone(&self.record))
  }

  /// Stops the team and waits for its [`ShutdownReport`].
  ///
  /// A stop is read at the team's next sample: it begins up to one sample period after it is
  /// asked. A graceful stop serves what is queued; at its deadline it becomes an aborting stop,
  /// with no grace, unless [`Deadline::with_grace`] gave it one.
  /// Dropped once it was polled, it has still stopped the team. Dropping the future before its
  /// first poll detaches the team. The report comes before the team lets the last values it holds
  /// go: tasks that are left are aborted after it, and their destructors may run after it too.
  ///
  /// The waker of the task that awaits this future is bound by the contract of a team documented
  /// on [`pooled::Producer`](crate::pooled::Producer). Dropping the future drops that waker, and a
  /// panic of that drop has nobody to tell: it is disposed of.
  pub async fn shutdown(mut self, how: Shutdown) -> ShutdownReport {
    let raised = match how {
      Shutdown::Graceful(Deadline(None)) => Raised {
        stopping: Stopping::Graceful,
        limit: None,
        grace: None,
      },
      Shutdown::Graceful(Deadline(Some((duration, grace)))) => Raised {
        stopping: Stopping::Graceful,
        limit: Some(duration),
        grace: grace.limit(),
      },
      Shutdown::Abort(grace) => Raised {
        stopping: Stopping::Aborting,
        limit: grace.limit(),
        grace: None,
      },
    };
    self.record.stop.raise(raised);
    // The receiver stays in its place while it is awaited: dropped there, it lets this caller's
    // waker go under a catch.
    if let Some(rx) = self.shutdown.get_mut()
      && let Ok(report) = rx.await
    {
      return report;
    }
    self.record.report(self.record.published().detached)
  }
}

impl fmt::Debug for Team {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Team").finish_non_exhaustive()
  }
}

#[cfg(test)]
mod tests;
