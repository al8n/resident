//! Who hears a team's own facts, and what each fact carries.

use core::{any::Any, fmt, panic::AssertUnwindSafe, time::Duration};
use std::panic::catch_unwind;

use packvec::Utf8Bytes;

use crate::{
  Effective, Limit, Member, OutcomeKind,
  claim::{dispose, message},
};

/// Who hears a team's own facts, as they happen.
///
/// Its call and its drop are [caller code](crate#caller-code).
///
/// With the feature `tracing`, the process's `tracing` subscriber is told each event first. An
/// event reaches the subscriber that is current on the thread that tells it: the global one on a
/// team's own threads. A subscriber that is set for one thread alone hears what that thread tells,
/// and no more.
pub trait Observer: Send + Sync + 'static {
  /// Hears one fact. It must not block.
  ///
  /// A [`Snapshot`](crate::Snapshot) that is read inside this call may not show `event` yet: a
  /// team's rows are published after the events of the input that changed them.
  ///
  /// It is called on a member's thread or task, on the team's supervisor, on its flusher, on a
  /// blocking thread, and on a sender's own thread inside its `send`.
  fn observe(&self, event: &Event) {
    let _ = event;
  }
}

/// An observer that hears nothing.
impl Observer for () {}

/// The caller's `observer`, as every teller of the team `label` shares it: with the feature
/// `tracing`, behind the process's subscriber, which is told first.
#[cfg(feature = "tracing")]
pub(crate) fn observed<Obs: Observer>(observer: Obs, label: &str) -> std::sync::Arc<dyn Observer> {
  std::sync::Arc::new(crate::traced::Traced::new(observer, label))
}

/// The caller's `observer`, as every teller of a team shares it.
#[cfg(not(feature = "tracing"))]
pub(crate) fn observed<Obs: Observer>(observer: Obs, _label: &str) -> std::sync::Arc<dyn Observer> {
  std::sync::Arc::new(observer)
}

/// Hands `event` to `observer`, under a catch. An `observe` that panics is told once, as
/// `CallbackPanicked`, to that same observer; what that second call panics with is let go.
#[allow(dead_code, reason = "driven from step 2")]
pub(crate) fn tell<V: Observer + ?Sized>(observer: &V, event: &Event) {
  // Each catch wraps the observer's own call alone: the crate keeps nothing that an unwind out of
  // it could leave half written.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(|| observer.observe(event))) {
    let panicked = Event::CallbackPanicked(CallbackPanic::caught(CallbackKind::Observe, payload));
    if let Err(again) = catch_unwind(AssertUnwindSafe(|| observer.observe(&panicked))) {
      dispose(again);
    }
  }
}

/// Hands `event` to `observer`, under a catch, as [`tell`] does, on a driver's path, where the drop
/// of a caller's value must not run. What an `observe` panicked with, and what its one follow-up
/// panicked with, go into `payloads`, for the guard, once the first one's message is read.
#[allow(dead_code, reason = "driven from step 2")]
pub(crate) fn tell_keeping<V: Observer + ?Sized>(
  observer: &V,
  event: &Event,
  payloads: &mut Vec<Box<dyn Any + Send>>,
) {
  // Each catch wraps the observer's own call alone.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(|| observer.observe(event))) {
    let panicked = Event::CallbackPanicked(CallbackPanic::read(CallbackKind::Observe, &*payload));
    payloads.push(payload);
    if let Err(again) = catch_unwind(AssertUnwindSafe(|| observer.observe(&panicked))) {
      payloads.push(again);
    }
  }
}

/// One fact of a team.
#[derive(Debug, Clone, PartialEq, Eq, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Event {
  /// The team's two effective timeouts, each with the tier it came from. It is the first fact a
  /// team tells, at the launch, before any build starts, and it is told again at each live change
  /// of either timeout.
  Watched(Watch),
  /// A member's state stands.
  Built(Built),
  /// A member's state was lost, with the supervisor's account of it.
  Lost(LossReport),
  /// A member will not be built again.
  Retired(Retirement),
  /// A member has been silent for longer than the stall notice, or its turn, or its
  /// [`finish`](crate::Work::finish), has worked for longer: [`Stall::is_busy`] says which. A notice
  /// changes nothing.
  Slow(Stall),
  /// A member was taken out of service: a thread silent past its stall timeout or its build
  /// timeout, or a task that did not yield once it was cancelled. Nothing is built in its place
  /// until it ends. A thread that was taken out at its stall timeout is told [`Lost`](Event::Lost)
  /// when it returns, with the loss that its items were settled with; a team that has finished by
  /// then tells nothing.
  OutOfService(Stall),
  /// A lost member's streams were dealt with: handed off, or displaced.
  Reassigned(Reassignment),
  /// The team is dead: no member is left to serve it, or its downstream panicked as many times in
  /// a row as the restart limit.
  Died(Death),
  /// A thread was left behind: at a stop, or at its build's timeout.
  Detached(Member),
  /// One of the caller's own calls panicked, and the team caught it.
  CallbackPanicked(CallbackPanic),
  /// A defect of the crate's own was met, where the design says that it cannot come; or a lane
  /// vocabulary that names two indexes for one lane.
  Defect(Defect),
  /// The team stopped.
  Stopped(ShutdownReport),
}

/// One lost state: the member, how it was lost, how many items it held, and what was said.
///
/// It is an error, so a caller files it as a failure's reason. Its `Display` reads
/// ``member 2 of `decode` lost its state: …``. An item's outcome carries it, and the observer hears
/// the same loss inside the supervisor's [`LossReport`]: for a thread taken out of service, only
/// where that thread ends before the team has finished.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Loss {
  label: Utf8Bytes,
  member: Member,
  kind: LossKind,
  in_hand: usize,
  reason: Utf8Bytes,
}

impl Loss {
  /// The member whose state was lost.
  pub const fn member(&self) -> Member {
    self.member
  }

  /// How the state was lost.
  pub const fn kind(&self) -> LossKind {
    self.kind
  }

  /// How many items the member held when its state was lost.
  pub const fn in_hand(&self) -> usize {
    self.in_hand
  }

  /// What was said: a panic's message, the body's fault, or a build's error, as text. Empty where
  /// nothing was.
  pub const fn reason(&self) -> &Utf8Bytes {
    &self.reason
  }

  /// The state of `member`, of the team `label`, lost.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(
    label: Utf8Bytes,
    member: Member,
    kind: LossKind,
    in_hand: usize,
    reason: Utf8Bytes,
  ) -> Self {
    Self {
      label,
      member,
      kind,
      in_hand,
      reason,
    }
  }
}

impl fmt::Display for Loss {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "member {} of `{}` lost its state: {}",
      self.member.index(),
      self.label,
      self.kind.phrase()
    )?;
    if self.reason.as_str().is_empty() {
      Ok(())
    } else {
      write!(f, ": {}", self.reason)
    }
  }
}

impl std::error::Error for Loss {}

/// The supervisor's account of one loss: the loss, the member's consecutive losses once it is taken
/// in, and when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LossReport {
  loss: Loss,
  consecutive_losses: u32,
  at: fairlane::Moment,
}

impl LossReport {
  /// The loss.
  pub const fn loss(&self) -> &Loss {
    &self.loss
  }

  /// The member's consecutive losses as they stand when this loss is told. This loss is taken in,
  /// unless the supervision rule leaves it out: a suspect's death that explains its batch's loss,
  /// or a loss that such a death explained before it was told.
  ///
  /// So it is not always one more than the last loss's count. Nor is it always the count that the
  /// restart limit is held against: a loss that is told before its member's generation ends is
  /// judged at that end, and an explanation that comes between the two lowers the count. Once a
  /// stop has begun, or the team is dead, a loss is told and not taken in: this then reads the
  /// count as it stood.
  pub const fn consecutive_losses(&self) -> u32 {
    self.consecutive_losses
  }

  /// When the state was lost, by the team's clock.
  pub const fn at(&self) -> fairlane::Moment {
    self.at
  }

  /// The account of `loss`, after which the member's consecutive losses read `consecutive_losses`,
  /// told at `at`.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(loss: Loss, consecutive_losses: u32, at: fairlane::Moment) -> Self {
    Self {
      loss,
      consecutive_losses,
      at,
    }
  }
}

/// How a state was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none)]
#[non_exhaustive]
pub enum LossKind {
  /// The body panicked, and the panic was caught at the turn.
  Panicked,
  /// The body said its state is lost: it answered [`Fault::Fatal`](crate::Fault::Fatal).
  Declared,
  /// The member unwound past every catch.
  Crashed,
  /// A rebuild answered [`Unbuilt::Later`](crate::Unbuilt::Later).
  Unbuilt,
  /// The system gave no thread for a rebuild.
  Unspawned,
  /// The member was silent past its stall timeout: in its own code, or inside one poll under a
  /// wait's word, where the code that stands may be its downstream's or its service's.
  Stalled,
  /// The member was woken, and not run: in a wait, past its stall timeout; or in a call whose
  /// silence reached its stall timeout while its last sample period read it woken and not run.
  Starved,
  /// A rebuild ran past the team's build timeout.
  BuildTimedOut,
}

impl LossKind {
  /// What happened, as `Loss`'s `Display` says it.
  const fn phrase(self) -> &'static str {
    match self {
      Self::Panicked => "its body panicked",
      Self::Declared => "its body declared it lost",
      Self::Crashed => "it unwound past every catch",
      Self::Unbuilt => "its rebuild answered `Later`",
      Self::Unspawned => "the system gave no thread for its rebuild",
      Self::Stalled => "it was silent past its stall timeout",
      Self::Starved => "it was woken, and not run, when its stall timeout was reached",
      Self::BuildTimedOut => "its rebuild ran past the build timeout",
    }
  }
}

/// Which stop is under way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none)]
#[non_exhaustive]
pub enum Stopping {
  /// A graceful stop: what is queued is served first, until the stop's deadline.
  Graceful,
  /// An aborting stop: what is queued is let go.
  Aborting,
}

/// The team's two effective timeouts, each with the tier it came from.
///
/// Its `Display` reads `stall timeout: unlimited (from the deployment document); build timeout:
/// 3m (from the team kind's default)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Watch {
  stall_timeout: Effective<Limit>,
  build_timeout: Effective<Limit>,
}

impl Watch {
  /// How long a member may be silent before it is acted on, and the tier that wrote it.
  pub const fn stall_timeout(&self) -> Effective<Limit> {
    self.stall_timeout
  }

  /// How long one build of a member may take, and the tier that wrote it.
  pub const fn build_timeout(&self) -> Effective<Limit> {
    self.build_timeout
  }

  /// The two timeouts in force.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(
    stall_timeout: Effective<Limit>,
    build_timeout: Effective<Limit>,
  ) -> Self {
    Self {
      stall_timeout,
      build_timeout,
    }
  }
}

impl fmt::Display for Watch {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "stall timeout: {}; build timeout: {}",
      self.stall_timeout, self.build_timeout
    )
  }
}

/// A state that stands: the member, and how long its build took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Built {
  member: Member,
  took: Duration,
}

impl Built {
  /// The member whose state stands.
  pub const fn member(&self) -> Member {
    self.member
  }

  /// How long its build took, by the supervisor's clock.
  pub const fn took(&self) -> Duration {
    self.took
  }

  /// The state of `member`, built in `took`.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(member: Member, took: Duration) -> Self {
    Self { member, took }
  }
}

/// A member that is silent, or whose turn, or whose [`finish`](crate::Work::finish), has worked long:
/// what was read of it at one sample.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stall {
  member: Member,
  silence: Duration,
  busy_duration: Duration,
  in_hand: usize,
  kind: StallKind,
}

/// What a stall is: one of three silences, or the working time of a turn or of a `finish`.
#[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StallKind {
  /// A call's own: the code that stands is its body's.
  InCall,
  /// A member that was woken, and not run.
  Starved,
  /// One poll that does not return.
  InPoll,
  /// The working time of a turn, or of a `finish`: no silence.
  Busy,
}

impl Stall {
  /// The member.
  pub const fn member(&self) -> Member {
    self.member
  }

  /// How long the member has been silent, by the kind of the silence: for a call's own, its time
  /// since its last progress; for a member woken and not run, how long it has stood so; for one
  /// poll that does not return, how long it has stood in that poll. Under a wait's word the last
  /// two are counted on one heartbeat. A turn's working time is no silence, as
  /// [`is_busy`](Self::is_busy) says: what it reports is [`busy_duration`](Self::busy_duration),
  /// and the value here is then the time of the call the turn is in, since its last progress.
  pub const fn silence(&self) -> Duration {
    self.silence
  }

  /// How long its turn, or its [`finish`](crate::Work::finish), has worked, its waits left out. Each
  /// counts its own time alone.
  pub const fn busy_duration(&self) -> Duration {
    self.busy_duration
  }

  /// How many items it holds.
  pub const fn in_hand(&self) -> usize {
    self.in_hand
  }

  /// Whether the silence is a member's that was woken, and not run: in a wait, or in a call. A
  /// stall that takes a member out of service reads a call so only where its whole last sample
  /// period read it woken and not run; a notice reads it from the first sample that did.
  pub const fn is_starved(&self) -> bool {
    matches!(self.kind, StallKind::Starved)
  }

  /// Whether the silence is one poll that does not return.
  pub const fn is_in_poll(&self) -> bool {
    matches!(self.kind, StallKind::InPoll)
  }

  /// Whether this is a working time, and no silence: the member's turn, or its
  /// [`finish`](crate::Work::finish), has worked for longer than the stall notice, and
  /// [`busy_duration`](Self::busy_duration) is what passed it. Only a [`Slow`](Event::Slow) notice
  /// reads so.
  pub const fn is_busy(&self) -> bool {
    matches!(self.kind, StallKind::Busy)
  }

  /// A silence of `member`'s in a call of its own, as one sample read it.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn in_call(
    member: Member,
    silence: Duration,
    busy_duration: Duration,
    in_hand: usize,
  ) -> Self {
    Self {
      member,
      silence,
      busy_duration,
      in_hand,
      kind: StallKind::InCall,
    }
  }

  /// A silence of `member`'s in a wait that was woken and not run, as one sample read it.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn starved(
    member: Member,
    silence: Duration,
    busy_duration: Duration,
    in_hand: usize,
  ) -> Self {
    Self {
      member,
      silence,
      busy_duration,
      in_hand,
      kind: StallKind::Starved,
    }
  }

  /// A silence of `member`'s inside one poll that does not return, as one sample read it.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn in_poll(
    member: Member,
    silence: Duration,
    busy_duration: Duration,
    in_hand: usize,
  ) -> Self {
    Self {
      member,
      silence,
      busy_duration,
      in_hand,
      kind: StallKind::InPoll,
    }
  }

  /// A turn of `member`'s that has worked for longer than the stall notice, as one sample read it.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn busy(
    member: Member,
    silence: Duration,
    busy_duration: Duration,
    in_hand: usize,
  ) -> Self {
    Self {
      member,
      silence,
      busy_duration,
      in_hand,
      kind: StallKind::Busy,
    }
  }
}

/// What was done with a lost member's streams: how many were handed off, and how many displaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reassignment {
  member: Member,
  handed_off: usize,
  displaced: usize,
}

impl Reassignment {
  /// The lost member.
  pub const fn member(&self) -> Member {
    self.member
  }

  /// How many of its streams were handed off to another member.
  pub const fn handed_off(&self) -> usize {
    self.handed_off
  }

  /// How many of its streams were displaced.
  pub const fn displaced(&self) -> usize {
    self.displaced
  }

  /// `member`'s streams, dealt with.
  #[allow(
    dead_code,
    reason = "called from the stream table, which step 3 drives"
  )]
  pub(crate) const fn new(member: Member, handed_off: usize, displaced: usize) -> Self {
    Self {
      member,
      handed_off,
      displaced,
    }
  }
}

/// Why a member will not be built again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retirement {
  member: Member,
  cause: RetirementCause,
}

impl Retirement {
  /// The member that retired.
  pub const fn member(&self) -> Member {
    self.member
  }

  /// Why it will not be built again.
  pub const fn cause(&self) -> &RetirementCause {
    &self.cause
  }

  /// `member`, retired for `cause`.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(member: Member, cause: RetirementCause) -> Self {
    Self { member, cause }
  }
}

/// Why a member will not be built again.
#[derive(Debug, Clone, PartialEq, Eq, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum RetirementCause {
  /// Its consecutive losses reached the restart limit.
  RestartLimit,
  /// A rebuild answered [`Unbuilt::Never`](crate::Unbuilt::Never): the build's error, as its
  /// `Display` wrote it.
  Never(Utf8Bytes),
  /// A rebuild panicked: the panic's own message.
  Panicked(Utf8Bytes),
  /// A build had panicked before, so the team builds no more, and this member was lost.
  Poisoned,
}

/// Why the team died.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Death {
  member: Member,
  cause: DeathCause,
}

impl Death {
  /// The member that left last, or, where the team died of its downstream, the team's lowest
  /// member, since no member left.
  pub const fn member(&self) -> Member {
    self.member
  }

  /// Why the team died: why its last member left, or why the team ended with its members still
  /// standing.
  pub const fn cause(&self) -> &DeathCause {
    &self.cause
  }

  /// The team, dead with `member` and `cause`.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(member: Member, cause: DeathCause) -> Self {
    Self { member, cause }
  }
}

/// Why the team died: how its last member left, or why the team ended with its members still
/// standing.
#[derive(Debug, Clone, PartialEq, Eq, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum DeathCause {
  /// The last member retired.
  Retired(Retirement),
  /// The last member went out of service: a thread silent past its limit, or a task that did not
  /// yield once it was cancelled.
  OutOfService(Stall),
  /// The downstream's own code panicked as many times in a row as the restart limit, with no
  /// `send` returned between. [`Death::member`] then names the team's lowest member, since no
  /// member left.
  Downstream,
}

/// One of the caller's own calls that panicked, and the team caught.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallbackPanic {
  call: CallbackKind,
  reason: Utf8Bytes,
}

impl CallbackPanic {
  /// Which call panicked.
  pub const fn call(&self) -> CallbackKind {
    self.call
  }

  /// The panic's own message, as text.
  pub const fn reason(&self) -> &Utf8Bytes {
    &self.reason
  }

  /// A caught panic of `call`, which said `reason`.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(call: CallbackKind, reason: Utf8Bytes) -> Self {
    Self { call, reason }
  }

  /// A caught panic of `call`: its message as text, and its payload let go here, under a catch.
  #[allow(dead_code, reason = "driven from step 2")]
  pub(crate) fn caught(call: CallbackKind, payload: Box<dyn Any + Send>) -> Self {
    let reason = message(&*payload);
    dispose(payload);
    Self { call, reason }
  }

  /// A caught panic of `call`, read: its message as text. The payload stays its caller's, to let go
  /// where its drop may block.
  #[allow(dead_code, reason = "driven from step 2")]
  pub(crate) fn read(call: CallbackKind, payload: &(dyn Any + Send)) -> Self {
    Self {
      call,
      reason: message(payload),
    }
  }
}

/// Which of the caller's own calls panicked: each is named for the call that was caught.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none)]
#[non_exhaustive]
pub enum CallbackKind {
  /// [`Claim::settle`](crate::Claim::settle).
  Settle,
  /// [`Claim::is_withdrawn`](crate::Claim::is_withdrawn).
  IsWithdrawn,
  /// [`Observer::observe`]. With the feature `tracing`, also a panic of the process's `tracing`
  /// subscriber, whose text is the reason where both panicked.
  Observe,
  /// [`Downstream::poll_flush`](crate::Downstream::poll_flush).
  PollFlush,
  /// Another party's waker, where the team runs it; or one of the doors of the
  /// [`runtime`](crate::runtime) that the team runs on: `spawn`, `spawn_blocking`, `abort`,
  /// `detach`, or one of its timers.
  Waker,
  /// A destructor of a value the team lets go.
  Drop,
  /// One of a downstream's four marks: [`begun`](crate::Downstream::begun),
  /// [`requeued`](crate::Downstream::requeued), [`settled`](crate::Downstream::settled) or
  /// [`ended`](crate::Downstream::ended).
  Mark,
  /// A body's fingerprint of an item: [`Work::fingerprint`](crate::Work::fingerprint), or
  /// [`AsyncWork::fingerprint`](crate::AsyncWork::fingerprint).
  Fingerprint,
  /// A fault's [`Display`](core::fmt::Display), read where the team writes what a
  /// [`Fatal`](crate::Fault::Fatal) fault said.
  Display,
  /// [`Downstream::poll_ready`](crate::Downstream::poll_ready), inside a turn's `emit`.
  PollReady,
  /// [`Downstream::send`](crate::Downstream::send), inside a turn's `emit`.
  Send,
  /// A downstream's [`clone`](core::clone::Clone::clone): where the team makes a clone of its
  /// downstream, for a member or for its flusher, and where a turn's `emit` makes a fresh one.
  Clone,
  /// The [`Default`] that makes a stream's first state.
  StreamDefault,
}

/// A defect of the crate's own, met where the design says that it cannot come; or one of a lane
/// vocabulary that names two indexes for one lane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Defect {
  what: &'static str,
}

impl Defect {
  /// What of the crate's own went wrong.
  pub const fn what(&self) -> &'static str {
    self.what
  }

  /// The defect `what`.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(what: &'static str) -> Self {
    Self { what }
  }
}

/// What a stop did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShutdownReport {
  finished: usize,
  detached: usize,
  /// How many claims were settled with each outcome, each at its kind's index.
  counts: [usize; OutcomeKind::COUNT],
}

impl ShutdownReport {
  /// How many [`finish`](crate::Work::finish) hooks returned: one for each stream that a graceful
  /// stop found open and that had worked an item; in a pooled team, one for each member that had. A
  /// hook that panicked, or that came back once its member had been taken out of service, is not
  /// counted.
  pub const fn finished(&self) -> usize {
    self.finished
  }

  /// How many threads were told [`Detached`](Event::Detached): left behind in their build, or at
  /// the grace's end. A thread told [`OutOfService`](Event::OutOfService) before is not counted,
  /// and may still run.
  pub const fn detached(&self) -> usize {
    self.detached
  }

  /// How many of the team's items were settled with `kind`, from its launch to its stop.
  ///
  /// It is read as the stop's report is made: once every member has ended, or was left behind.
  /// What is settled later is not in it: by a thread that was left behind; by the team's flusher,
  /// where an aborting stop did not wait for its round; by a caller's call that was closing a
  /// stream as the team finished; or by nobody, where a claim is dropped with what held it, and
  /// reads [`Dropped`](OutcomeKind::Dropped). An item that was refused at its send was never the
  /// team's, and is in no count.
  pub const fn count(&self, kind: OutcomeKind) -> usize {
    self.counts[kind.index()]
  }

  /// A stop that finished `finished` streams, left `detached` threads behind, and settled the
  /// team's items as `counts` says, each kind at its index.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(
    finished: usize,
    detached: usize,
    counts: [usize; OutcomeKind::COUNT],
  ) -> Self {
    Self {
      finished,
      detached,
      counts,
    }
  }
}

#[cfg(test)]
mod tests;
