//! A pooled team: interchangeable members over one shared queue.

use core::{
  any::Any,
  fmt,
  future::{Future, poll_fn},
  marker::PhantomData,
  mem,
  num::{NonZeroU32, NonZeroUsize},
  panic::AssertUnwindSafe,
  pin::{Pin, pin},
  task::{Context, Poll},
  time::Duration,
};
use std::panic::{catch_unwind, resume_unwind};

use agnostic_lite::{JoinHandle as _, RuntimeLite};
use fairlane::{
  Lane, LaneOptions, Malformed, Moment, OwnedPermit, PerLane, Permit, Policy, Quota, Receiver,
  ReserveOwned, SendError, Sender, TryReserveError, TrySendError,
};
use futures_channel::{mpsc, oneshot};
use typenum::Unsigned;

use crate::{
  AboveCeiling, AsyncBuild, AsyncWork, Build, BuildFailure, CallbackKind, CallbackPanic, Claim,
  DEFAULT_BATCH, Downstream, Effective, Event, Fingerprint, LaunchFailure, Limit, Loss, Machine,
  MemberFailure, Observer, Parts, Refused, ResolveError, Returned, Staffed, Stopping, Team,
  TeamLane, TeamOptions, TryRefused, Unanswered, Unstaffed, Work,
  cell::LateMarks,
  claim::{Guarded, LateLends, discard, dispose, let_go},
  driver::{
    Counted, Driver, DriverConfig, DriverMode, FrameGuard, FramedDriver, Published, Raised, Record,
    TaskMode, ThreadMode,
  },
  event::{tell, tell_keeping},
  flusher::Flusher,
  held::Held,
  ledger::LostBatch,
  member::{Caught, LaunchSlot},
  park::Pinned,
  policy::{TeamClock, TeamPolicy},
  quarantine::Quarantine,
  requests::ReleaseReserve,
  supervisor::Supervisor,
  sync::{Arc, AtomicU64, AtomicUsize, Ordering},
  team::{ChannelSnapshot, Finished, LaneReading},
  ways::Pool,
};

/// A pooled team's options: what every team has, the lanes of its queue, and each lane's batch cap
/// and ceiling, pass limit, and longest wait.
///
/// A door that takes a lane reads its table at the lane's index, as `fairlane`'s `PerLane` does:
/// with a hand-written vocabulary that breaks `Lane`'s contract, it can panic. A vocabulary whose
/// `from_index` is not `Some` below its count panics where a table is built over it, in
/// [`new`](Self::new) and again in [`resolve`](Self::resolve), through `PerLane::from_fn`: neither
/// refuses it by name. What [`resolve`](Self::resolve) refuses by name, before it reads any table
/// at a lane's index, is what `fairlane` refuses of the lanes that `from_index` answers, such as an
/// index that does not round-trip. A lane whose index is not below the count, and that no index
/// answers, is invisible to it: `resolve` succeeds, and a door that takes that lane panics.
///
/// # Its document
///
/// Behind the `serde` feature the options are a map. `team`, the team's own options, is required,
/// and so is `lanes`: `fairlane`'s map of each lane's options under the lane's name, which names
/// every lane, each with its `capacity`. `batch`, `batch_ceiling`, `pass_limit` and `max_wait` are
/// lane tables: maps keyed by lane name, each of which names any of the lanes, and a lane it leaves
/// out keeps its default. A pass limit is a number above zero, and a longest wait a duration;
/// either may be the word `unlimited`, which takes that rule off the lane. A `null` is refused by
/// name, as is an unknown field, an unknown lane, or a lane named twice; but inside `lanes` each
/// value is `fairlane`'s to read, and a lane's `express` that is `null` reads as left out. Every
/// field is written, with every lane, but `batch_ceiling`, which holds the lanes that have a
/// ceiling and is left out where none has. In TOML each field is a table of its own.
///
/// Reading builds the options through [`new`](Self::new), and puts each value of a lane table at
/// the position whose lane bears its name, as `fairlane` reads `lanes`: it reads no lane's own
/// index. So it panics only where `new` does, for a hand-written vocabulary that breaks `Lane`'s
/// contract, and a vocabulary whose index does not round-trip is read, for
/// [`resolve`](Self::resolve) to refuse.
///
/// ```toml
/// [team]
/// width = { fixed = 4 }
/// stall_timeout = "30s"
/// build_timeout = "3m"
///
/// [lanes]
/// interactive = { capacity = 64 }
/// batch = { capacity = 1024 }
///
/// [batch]
/// batch = 32
///
/// [pass_limit]
/// interactive = "unlimited"
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options<L: TeamLane> {
  team: TeamOptions,
  lanes: fairlane::Options<L>,
  batch: PerLane<NonZeroUsize, L>,
  ceiling: PerLane<Option<NonZeroUsize>, L>,
  pass_limit: PerLane<Option<NonZeroU32>, L>,
  max_wait: PerLane<Option<Duration>, L>,
}

impl<L: TeamLane> Options<L> {
  /// A pooled team's options: `team`, and the `lanes` of its queue, each with its capacity, which
  /// is required.
  ///
  /// Each lane's batch cap is [`DEFAULT_BATCH`], with no ceiling written. Its pass limit and its
  /// longest wait are `fairlane`'s own defaults.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `from_index` is not `Some` below its count, which
  /// breaks the trait's contract: the tables are built through [`PerLane::from_fn`].
  pub fn new(team: TeamOptions, lanes: fairlane::Options<L>) -> Self {
    Self {
      team,
      lanes,
      batch: PerLane::from_fn(|_| DEFAULT_BATCH),
      ceiling: PerLane::from_fn(|_| None),
      pass_limit: PerLane::from_fn(|_| Some(fairlane::DEFAULT_PASS_LIMIT)),
      max_wait: PerLane::from_fn(|_| Some(fairlane::DEFAULT_MAX_WAIT)),
    }
  }

  /// These options, resolved against `machine`: the width is read once; the vocabulary is checked
  /// as `fairlane` checks a channel's, before any table is read at a lane's index; and the team's
  /// queue is made once, for an item of no size, and let go.
  ///
  /// # Errors
  ///
  /// [`ResolveError`], by name: a width past the most members a team can number; a sample period
  /// of zero, or longer than a team's clock counts; the vocabulary as `fairlane` refuses it, with
  /// no lane, an index that does not round-trip, or more than 254 lanes; a lane's batch cap above
  /// its ceiling; the lanes' express order and capacities as `fairlane` refuses them, each in this
  /// vocabulary's own indices; and a suspects lane, the width times the largest batch ceiling, too
  /// large for a ring.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `from_index` is not `Some` below its count, which
  /// breaks the trait's contract: the vocabulary is probed through [`PerLane::from_fn`].
  pub fn resolve(&self, machine: &Machine) -> Result<Resolved<L>, ResolveError> {
    let width = self.team.width().resolve(machine)?;
    self.team.check_sample_period()?;
    // The vocabulary, as `fairlane` refuses it, before any table below is read at a lane's index:
    // the team's two bands would hide a vocabulary of no lane. Every lane is express here, so that
    // the express order is judged once, by the team's channel, with the caller's own words for it.
    let vocabulary =
      fairlane::Options::<L>::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN).with_express(true));
    fairlane::channel::<(), L>(vocabulary).map_err(ResolveError::Lanes)?;
    let mut largest = NonZeroUsize::MIN;
    for (lane, &batch) in self.batch.iter() {
      let ceiling = self.batch_ceiling(lane);
      if let Some(above) = AboveCeiling::new(lane.index(), batch, ceiling) {
        return Err(ResolveError::AboveCeiling(above));
      }
      largest = largest.max(ceiling);
    }
    let suspects = width
      .checked_mul(largest)
      .ok_or(ResolveError::SuspectsTooLarge)?;
    let bands = fairlane::Options::<Band<L>>::from_fn(|band| match band {
      Band::Wake => LaneOptions::new(NonZeroUsize::MIN),
      Band::Suspect => LaneOptions::new(suspects),
      Band::Work(lane) => *self.lanes.lane(lane),
    });
    fairlane::channel::<(), Band<L>>(bands.clone()).map_err(band_refusal)?;
    Ok(Resolved {
      options: self.clone(),
      width,
      bands,
    })
  }

  /// What the team has as every team does.
  pub const fn team(&self) -> &TeamOptions {
    &self.team
  }

  /// The lanes of the team's queue.
  pub const fn lanes(&self) -> &fairlane::Options<L> {
    &self.lanes
  }

  /// The most items of one batch that `lane` gives: its batch cap.
  pub fn batch(&self, lane: L) -> NonZeroUsize {
    *self.batch.get(lane)
  }

  /// The same options, with `batch` as `lane`'s batch cap.
  #[must_use]
  pub fn with_batch(mut self, lane: L, batch: NonZeroUsize) -> Self {
    *self.batch.get_mut(lane) = batch;
    self
  }

  /// The most `lane`'s batch cap may ever be raised to, live: the ceiling that was written, and
  /// the lane's cap where none was.
  pub fn batch_ceiling(&self, lane: L) -> NonZeroUsize {
    let cap = self.batch(lane);
    self.ceiling.get(lane).unwrap_or(cap)
  }

  /// The same options, with `ceiling` as `lane`'s batch ceiling.
  #[must_use]
  pub fn with_batch_ceiling(mut self, lane: L, ceiling: NonZeroUsize) -> Self {
    *self.ceiling.get_mut(lane) = Some(ceiling);
    self
  }

  /// How many times `lane` may be passed over before it is owed service; `None`: it may starve.
  pub fn pass_limit(&self, lane: L) -> Option<NonZeroU32> {
    *self.pass_limit.get(lane)
  }

  /// The same options, with `pass_limit` for `lane`. `None` takes that rule off the lane, as
  /// `fairlane`'s `PassLimit::with_lane` does.
  #[must_use]
  pub fn with_pass_limit(mut self, lane: L, pass_limit: Option<NonZeroU32>) -> Self {
    *self.pass_limit.get_mut(lane) = pass_limit;
    self
  }

  /// How long `lane`'s oldest item may wait before the lane is owed service; `None`: it may
  /// starve.
  pub fn max_wait(&self, lane: L) -> Option<Duration> {
    *self.max_wait.get(lane)
  }

  /// The same options, with `max_wait` for `lane`. `None` takes that rule off the lane, as
  /// `fairlane`'s `Elapsed::with_lane` does.
  #[must_use]
  pub fn with_max_wait(mut self, lane: L, max_wait: Option<Duration>) -> Self {
    *self.max_wait.get_mut(lane) = max_wait;
    self
  }
}

/// `fairlane`'s refusal of a pooled team's channel, in the caller's own lane indices.
///
/// The suspects band's capacity is the team's own number. A refusal of the wake band, or of a
/// table that spans every lane, is carried as `fairlane` gives it: index 0.
fn band_refusal(refused: Malformed) -> ResolveError {
  match refused {
    Malformed::Capacity(1) => ResolveError::SuspectsTooLarge,
    Malformed::Indices(band) if band >= 2 => {
      ResolveError::Lanes(Malformed::Indices(caller_lane(band)))
    }
    Malformed::ExpressBehind(band) if band >= 2 => {
      ResolveError::Lanes(Malformed::ExpressBehind(caller_lane(band)))
    }
    Malformed::Capacity(band) if band >= 2 => {
      ResolveError::Lanes(Malformed::Capacity(caller_lane(band)))
    }
    other => ResolveError::Lanes(other),
  }
}

/// The caller's own index of the band at `band`, which is 2 or more: the team's two bands come
/// first.
const fn caller_lane(band: usize) -> usize {
  band - 2
}

/// A pooled team's options, resolved against a machine: a machine's fact. Its constructor takes
/// it, and no other kind's.
#[derive(Debug, Clone)]
pub struct Resolved<L: TeamLane> {
  options: Options<L>,
  width: NonZeroUsize,
  bands: fairlane::Options<Band<L>>,
}

impl<L: TeamLane> Resolved<L> {
  /// The stall timeout in force, with the tier it came from: the same as its options answer.
  pub fn stall_timeout(&self) -> Effective<Limit> {
    self.options.team.stall_timeout().effective()
  }

  /// The build timeout in force, with the tier it came from: the same as its options answer.
  pub fn build_timeout(&self) -> Effective<Limit> {
    self.options.team.build_timeout().effective()
  }

  /// The numbers every team has, as they will be used.
  pub(crate) const fn team(&self) -> &TeamOptions {
    &self.options.team
  }

  /// How many members the team has, on this machine.
  pub(crate) const fn width(&self) -> NonZeroUsize {
    self.width
  }

  /// `lane`'s batch cap.
  pub(crate) fn batch(&self, lane: L) -> NonZeroUsize {
    self.options.batch(lane)
  }

  /// `lane`'s batch ceiling: the one written, or its cap.
  pub(crate) fn batch_ceiling(&self, lane: L) -> NonZeroUsize {
    self.options.batch_ceiling(lane)
  }

  /// How many blamed fingerprints the team remembers.
  pub(crate) const fn quarantine(&self) -> usize {
    self.options.team.quarantine()
  }

  /// `lane`'s pass limit.
  pub(crate) fn pass_limit(&self, lane: L) -> Option<NonZeroU32> {
    self.options.pass_limit(lane)
  }

  /// `lane`'s longest wait.
  pub(crate) fn max_wait(&self, lane: L) -> Option<Duration> {
    self.options.max_wait(lane)
  }

  /// The lanes of the team's channel, as `resolve` made it: the two bands, and the caller's lanes.
  pub(crate) const fn bands(&self) -> &fairlane::Options<Band<L>> {
    &self.bands
  }

  /// What one take of a member's may bring, as [`quota_over`] makes it over the caps as they were
  /// resolved.
  #[allow(dead_code, reason = "used by unit tests to build a resolved quota")]
  pub(crate) fn quota(&self) -> Quota<Band<L>> {
    quota_over(&self.options.batch)
  }
}

/// What one take of a member's may bring, over `caps`, one batch cap for each of the caller's
/// lanes: up to the largest of them; a lane's cap at most, where the batch holds an item of that
/// lane; and a suspect, or a wake token, alone.
fn quota_over<L: TeamLane>(caps: &PerLane<NonZeroUsize, L>) -> Quota<Band<L>> {
  let largest = caps
    .iter()
    .map(|(_, &cap)| cap)
    .max()
    .unwrap_or(NonZeroUsize::MIN);
  let bands = Quota::up_to(largest.get())
    .limit_with(Band::Wake, 1)
    .limit_with(Band::Suspect, 1);
  caps.iter().fold(bands, |quota, (lane, &cap)| {
    quota.limit_with(Band::Work(lane), cap.get())
  })
}

/// The team's live batch caps: one cap for each of the caller's lanes, and one version.
///
/// A [`set`](Self::set) writes its cap, and THEN moves the version. A take reads the version, and
/// THEN the caps, and keeps the version that it read. So a take that begins after a set has
/// returned reads that cap; and a take that read the caps beside a set finds the version moved at
/// its next take, and reads them again. The version is written and read `SeqCst`: with a `Relaxed`
/// version, a take could read the moved version beside an old cap, and keep both.
pub(crate) struct Caps<L: TeamLane> {
  caps: PerLane<AtomicUsize, L>,
  version: AtomicU64,
}

impl<L: TeamLane> Caps<L> {
  /// The caps as `resolved` resolved them, at the first version.
  pub(crate) fn new(resolved: &Resolved<L>) -> Self {
    Self {
      caps: PerLane::from_fn(|lane| AtomicUsize::new(resolved.batch(lane).get())),
      version: AtomicU64::new(0),
    }
  }

  /// `lane`'s cap is `cap` from now on, which its caller has read against the lane's ceiling. The
  /// cap is written FIRST, and then the version moves.
  pub(crate) fn set(&self, lane: L, cap: NonZeroUsize) {
    self.caps.get(lane).store(cap.get(), Ordering::SeqCst);
    // A set is a caller's call: the version never reaches its top.
    self
      .version
      .update(Ordering::SeqCst, Ordering::SeqCst, |version| {
        version.saturating_add(1)
      });
  }

  /// The version: what a take reads first.
  pub(crate) fn version(&self) -> u64 {
    self.version.load(Ordering::SeqCst)
  }

  /// A take's reading: the version first, and then the caps. Answers the version it read, and the
  /// quota made over those caps.
  pub(crate) fn read(&self) -> (u64, Quota<Band<L>>) {
    let version = self.version();
    let caps = PerLane::from_fn(|lane| {
      NonZeroUsize::new(self.caps.get(lane).load(Ordering::SeqCst)).unwrap_or(NonZeroUsize::MIN)
    });
    (version, quota_over(&caps))
  }
}

/// A member's quota over the team's live caps, with the version it was made at.
pub(crate) struct LiveQuota<L: TeamLane> {
  version: u64,
  quota: Quota<Band<L>>,
}

impl<L: TeamLane> LiveQuota<L> {
  /// A quota made over `caps` as they read now.
  pub(crate) fn new(caps: &Caps<L>) -> Self {
    let (version, quota) = caps.read();
    Self { version, quota }
  }

  /// The quota of one take, with its version: made again over `caps` only where their version
  /// moved since it was made, and kept with the version that the take read. A take hands both to
  /// its receiver cell, whose parked wait takes again where the version moved.
  pub(crate) fn take(&mut self, caps: &Caps<L>) -> (u64, &Quota<Band<L>>) {
    if caps.version() != self.version {
      let (version, quota) = caps.read();
      self.version = version;
      self.quota = quota;
    }
    (self.version, &self.quota)
  }
}

/// The lanes of a pooled team's channel: the team's own two bands, both express, in front of the
/// caller's lanes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Band<L> {
  /// Wakes a member: a lane of capacity one.
  Wake,
  /// The suspects of a lost batch, offered again one at a time: the width times the largest batch
  /// ceiling.
  Suspect,
  /// One of the caller's own lanes, two places further on.
  Work(L),
}

impl<L: TeamLane> Lane for Band<L> {
  type N = L::Bands;

  #[inline]
  fn index(self) -> usize {
    match self {
      Self::Wake => 0,
      Self::Suspect => 1,
      // Saturating, so that an index a broken vocabulary answers out of its range stays out of
      // this one, where `fairlane` refuses it, and never wraps onto a band.
      Self::Work(lane) => lane.index().saturating_add(2),
    }
  }

  #[inline]
  fn from_index(index: usize) -> Option<Self> {
    match index {
      0 => Some(Self::Wake),
      1 => Some(Self::Suspect),
      _ => L::from_index(index - 2).map(Self::Work),
    }
  }

  #[inline]
  fn as_str(self) -> &'static str {
    match self {
      Self::Wake => "wake",
      Self::Suspect => "suspect",
      Self::Work(lane) => lane.as_str(),
    }
  }

  #[inline]
  fn is_express(self) -> bool {
    match self {
      Self::Wake | Self::Suspect => true,
      Self::Work(lane) => lane.is_express(),
    }
  }
}

/// What travels in a pooled team's queue: an item, its claim's guard, and the member's own copy of
/// what the item's outputs are filed under. A suspect's envelope also carries the lost batch it was
/// let go with; its first place is its guard's.
///
/// Its drop never unwinds: a channel drops what it still holds with no catch of its own, and a
/// second panic in one teardown aborts the process. So the claim's guard reads `Dropped` first, as
/// its caller waits for that; then the payload, and the copy of the origin, are let go, each under
/// a catch of its own, and what they panicked with is disposed of.
pub(crate) struct Envelope<I, G: Claim> {
  item: Option<I>,
  claim: Option<Guarded<G>>,
  /// The member's own copy of the claim's origin, cloned once at the send.
  origin: Option<G::Origin>,
  /// A suspect's lost batch.
  batch: Option<Arc<LostBatch>>,
  /// Whether the item ends its stream. A pooled team's never does.
  last: bool,
}

impl<I, G: Claim> Envelope<I, G> {
  /// A fresh item's envelope, which guards its claim. The claim's `origin` is read once, here, on
  /// the sender's thread, and cloned once for the member that will take the item.
  ///
  /// Both calls are the sender's own, and are not caught: where either unwinds, the claim and what
  /// was read of it are dropped as [`Guarded::with_copy`] says, the item is dropped under a catch
  /// of its own, with nobody to tell, and only then does the panic go on, as it was.
  pub(crate) fn new(item: I, claim: G) -> Self {
    // The closure owns the claim, which its guard's door lets go on an unwind of its own, and
    // writes nothing of the crate's.
    let (claim, origin) = match catch_unwind(AssertUnwindSafe(move || Guarded::with_copy(claim))) {
      Ok(guarded) => guarded,
      Err(panic) => {
        discard(item);
        resume_unwind(panic)
      }
    };
    Self {
      item: Some(item),
      claim: Some(claim),
      origin: Some(origin),
      batch: None,
      last: false,
    }
  }

  /// The same envelope, whose item ends its stream.
  #[allow(dead_code, reason = "sent by a keyed team's producer")]
  pub(crate) const fn ending(mut self) -> Self {
    self.last = true;
    self
  }

  /// Whether the item ends its stream.
  pub(crate) const fn is_last(&self) -> bool {
    self.last
  }

  /// A suspect's envelope: its claim's guard, which keeps its first place; `origin`, the member's
  /// copy, taken back from the turn it was lent to; and `batch`, the lost batch it was let go with.
  pub(crate) fn suspect(
    item: I,
    claim: Guarded<G>,
    origin: G::Origin,
    batch: Arc<LostBatch>,
  ) -> Self {
    Self {
      item: Some(item),
      claim: Some(claim),
      origin: Some(origin),
      batch: Some(batch),
      last: false,
    }
  }

  /// A suspect's lost batch. `None` for a fresh item.
  pub(crate) const fn batch(&self) -> Option<&Arc<LostBatch>> {
    self.batch.as_ref()
  }

  /// Takes the envelope apart, once: the payload, its claim's guard, and the member's copy of the
  /// origin. Whoever opens it reads [`batch`](Self::batch) before.
  pub(crate) fn open(mut self) -> (I, Guarded<G>, G::Origin) {
    let item = self
      .item
      .take()
      .expect("an envelope holds its item until it is opened");
    let claim = self
      .claim
      .take()
      .expect("an envelope holds its claim until it is opened");
    let origin = self
      .origin
      .take()
      .expect("an envelope holds its origin until it is opened");
    (item, claim, origin)
  }
}

impl<I, G: Claim> Drop for Envelope<I, G> {
  fn drop(&mut self) {
    // Its guard settles `Dropped`, and lets its own origin go, each under a catch of its own.
    drop(self.claim.take());
    if let Some(item) = self.item.take() {
      discard(item);
    }
    if let Some(origin) = self.origin.take() {
      discard(origin);
    }
  }
}

/// One message of a pooled team's channel, which names its own band.
pub(crate) enum Banded<I, G: Claim, L> {
  /// One item of a lost batch, asked again alone.
  Suspect(Envelope<I, G>),
  /// One item, in the caller's lane it was reserved in.
  Work(L, Envelope<I, G>),
  /// A wake token: it carries nothing, and a member that takes one lets it go.
  #[allow(dead_code, reason = "constructed by keyed/pipelined teams and tests")]
  Wake,
}

impl<I, G: Claim, L> Banded<I, G, L> {
  /// The envelope the message carries; `None` for a wake token.
  fn into_envelope(self) -> Option<Envelope<I, G>> {
    match self {
      Self::Suspect(envelope) | Self::Work(_, envelope) => Some(envelope),
      Self::Wake => None,
    }
  }
}

/// What one take of a member's brings: the messages of a pooled team's channel, as they left it.
pub(crate) type Batch<I, G, L> = Vec<fairlane::Received<Banded<I, G, L>, Band<L>>>;

/// A suspect that did not go back into its lane, handed back.
pub(crate) struct Unsent<I, G: Claim> {
  /// The suspect's envelope.
  pub(crate) envelope: Envelope<I, G>,
  /// Whether its lane was full; where not, the channel was closed.
  pub(crate) full: bool,
}

/// Where a member sends a suspect again: the team's channel, with the channel's own types erased.
pub(crate) trait Suspects<I, G: Claim> {
  /// Sends `envelope`, a suspect, into the suspects band without waiting; or hands it back.
  fn resend(&self, envelope: Envelope<I, G>) -> Result<(), Unsent<I, G>>;
}

impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> Suspects<I, G>
  for Sender<Banded<I, G, L>, Band<L>, Y>
{
  fn resend(&self, envelope: Envelope<I, G>) -> Result<(), Unsent<I, G>> {
    resend(self, envelope)
  }
}

/// A suspect, into the suspects band, without waiting: or its envelope handed back, with whether
/// the band was full.
///
/// This door, [`send`] and [`send_owned`] are the one way a team's own message enters its channel:
/// each makes its message from its own band.
pub(crate) fn resend<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>>(
  tx: &Sender<Banded<I, G, L>, Band<L>, Y>,
  envelope: Envelope<I, G>,
) -> Result<(), Unsent<I, G>> {
  tx.try_send(Band::Suspect, Banded::Suspect(envelope))
    .map_err(|refused| {
      let (message, full) = match refused {
        TrySendError::Full(message) => (message, true),
        TrySendError::Closed(message) => (message, false),
      };
      Unsent {
        envelope: handed_back(message),
        full,
      }
    })
}

/// An item, through the permit it was reserved with: its band is the permit's own lane, one of the
/// caller's. A permit of another band is a defect of the crate's own, and hands the envelope back,
/// once the permit is let go under a catch; so does a lane that closed after its permit was
/// granted.
///
/// `Ok` says that the envelope has left the caller's hands, and not that its item was queued. The
/// permit's send runs wakers, which are not the crate's own code, and one that panics unwinds out
/// of it. That panic is caught here, and its payload is discarded with nobody to tell, since this
/// door keeps no list of what it caught. The send answers `Ok`, since such a send never leaves the
/// envelope with the caller. Either its item was committed, and the waker of a receive it made
/// ready panicked: its member settles its claim. Or its lane had spent its last position: the
/// close of that lane woke the waker that panicked before the item was handed back, and that
/// unwind dropped the envelope, whose guard settled the claim `Dropped`. The claim tells which,
/// and no caller has a reason to send the item again. `Err` keeps its meaning: the envelope was
/// refused, and it is still the caller's.
pub(crate) fn send<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>>(
  permit: Permit<'_, Banded<I, G, L>, Band<L>, Y>,
  envelope: Envelope<I, G>,
) -> Result<(), Envelope<I, G>> {
  let Band::Work(lane) = permit.lane() else {
    // A permit's drop gives its room back, and wakes the reserve that room is granted to: let go
    // first, so that no waker's unwind drops the envelope on its way back.
    discard(permit);
    return Err(envelope);
  };
  caught_send(move || permit.send(Banded::Work(lane, envelope)))
}

/// [`send`], through a permit that owns its channel. Its answers mean what `send`'s do, and its
/// item can be dropped one more way. The permit's sender goes once its send has answered; where it
/// was the channel's last sender, it closes the channel, and a waker that close runs can panic. A
/// panic after a commit leaves the item queued, as in `send`. A panic after a refusal drops the
/// refused envelope in that unwind, and its guard settles the claim `Dropped`. Either panic is
/// caught, its payload is discarded with nobody to tell, and the send answers `Ok`.
pub(crate) fn send_owned<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>>(
  permit: OwnedPermit<Banded<I, G, L>, Band<L>, Y>,
  envelope: Envelope<I, G>,
) -> Result<(), Envelope<I, G>> {
  let Band::Work(lane) = permit.lane() else {
    // As in `send`: the permit is let go first, under a catch.
    discard(permit);
    return Err(envelope);
  };
  caught_send(move || permit.send(Banded::Work(lane, envelope)))
}

/// A permit's send of a work item, `send`, run under a catch, and answered as [`send`] says: `Ok`
/// where it committed its item, or unwound; the envelope, where the channel refused it.
fn caught_send<I, G: Claim, L>(
  send: impl FnOnce() -> Result<(), SendError<Banded<I, G, L>>>,
) -> Result<(), Envelope<I, G>> {
  // The closure owns the permit and the message alone: an unwind out of the send has committed the
  // item, or dropped it.
  match catch_unwind(AssertUnwindSafe(send)) {
    Ok(Ok(())) => Ok(()),
    Ok(Err(SendError(message))) => Err(handed_back(message)),
    Err(payload) => {
      dispose(payload);
      Ok(())
    }
  }
}

/// The envelope of a message that the channel handed back: the message these doors made, which
/// carries one.
fn handed_back<I, G: Claim, L>(message: Banded<I, G, L>) -> Envelope<I, G> {
  message
    .into_envelope()
    .expect("a message handed back carries the envelope it was made with")
}

/// The one way a caller's item enters a team's channel: the channel's sender, the team's record,
/// its quarantine, the body's `fingerprint`, and the team's observer, which hears what panicked at
/// a send, on the sender's own thread. A producer, a permit and an owned permit are thin handles
/// over it.
pub(crate) struct Inlet<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> {
  /// Held: the last sender's release closes the channel, which wakes whoever waits on it.
  tx: Held<InletSender<I, G, L, Y>>,
  record: Arc<Record>,
  quarantine: Arc<Quarantine>,
  fingerprint: fn(&I) -> Option<Fingerprint>,
  /// Held: the last reference's release runs the observer's own drop.
  observer: Held<std::sync::Arc<dyn Observer>>,
}

/// A team's channel's permit, as the inlet hands it out: room held in one lane, borrowed from the
/// inlet, for one send. The permit is held in its place, and taken out only for its send. A permit
/// that is let go unsent gives its room back, which wakes the reserve that the room is granted to:
/// that drop is another party's code, and its place lets it go under a catch, whoever lets the
/// permit go, and however.
pub(crate) struct InletPermit<'a, I, G: Claim, L: TeamLane, Y: Policy<Band<L>>>(
  Held<ChannelPermit<'a, I, G, L, Y>>,
);

/// A team's channel's permit, as the channel grants it.
pub(crate) type ChannelPermit<'a, I, G, L, Y> = Permit<'a, Banded<I, G, L>, Band<L>, Y>;

impl<'a, I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> InletPermit<'a, I, G, L, Y> {
  /// The permit the channel granted, held in its place.
  const fn new(permit: ChannelPermit<'a, I, G, L, Y>) -> Self {
    Self(Held::new(permit))
  }

  /// The permit, out of its place, for its send.
  fn into_permit(self) -> ChannelPermit<'a, I, G, L, Y> {
    self
      .0
      .into_inner()
      .expect("a borrowed permit holds its permit until its send")
  }
}

/// A team's channel's sender, as the inlet keeps it.
pub(crate) type InletSender<I, G, L, Y> = Sender<Banded<I, G, L>, Band<L>, Y>;

/// A team's channel's owned permit, as the inlet's owned reserve holds it.
pub(crate) type InletOwnedPermit<I, G, L, Y> = OwnedPermit<Banded<I, G, L>, Band<L>, Y>;

impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> Inlet<I, G, L, Y> {
  /// The inlet of a team, over its channel's sender `tx`, its `record`, its `quarantine`, the
  /// body's `fingerprint` and its `observer`.
  pub(crate) fn new(
    tx: Sender<Banded<I, G, L>, Band<L>, Y>,
    record: Arc<Record>,
    quarantine: Arc<Quarantine>,
    fingerprint: fn(&I) -> Option<Fingerprint>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self {
      tx: Held::new(tx),
      record,
      quarantine,
      fingerprint,
      observer: Held::new(observer),
    }
  }

  pub(crate) const fn record(&self) -> &Arc<Record> {
    &self.record
  }

  /// The channel's sender, which the inlet keeps until it goes.
  fn tx(&self) -> &InletSender<I, G, L, Y> {
    self
      .tx
      .get()
      .expect("an inlet keeps its sender until it goes")
  }

  /// The team's observer, which the inlet keeps until it goes.
  fn observer(&self) -> &dyn Observer {
    &**self
      .observer
      .get()
      .expect("an inlet keeps its observer until it goes")
  }

  /// A reserve of room in `lane`. The refusing flag is read first: a team that refuses answers
  /// its recorded refusal at once. Otherwise it is the channel's reserve, and a channel that
  /// answers closed answers the recorded refusal.
  ///
  /// Dropped before it answers, the channel's reserve is let go under a catch: a reserve that was
  /// granted room passes it on, and wakes the reserve it passes it to, whose waker is not the
  /// crate's own code. What that wake panicked with is discarded, with nobody to tell.
  ///
  /// A poll of the channel's reserve that panics goes on through this one, once that reserve is let
  /// go: this future holds nothing else of its own.
  #[expect(
    clippy::result_large_err,
    reason = "the refusal is the cold path, and its type is the public refusal"
  )]
  pub(crate) async fn reserve(&self, lane: L) -> Result<InletPermit<'_, I, G, L, Y>, Refused> {
    if self.record.is_refusing() {
      return Err(self.refused());
    }
    match reserved(self.tx().reserve(Band::Work(lane))).await {
      Ok(Ok(permit)) => Ok(InletPermit::new(permit)),
      Ok(Err(fairlane::Closed)) => Err(self.refused()),
      Err(panic) => resume_unwind(panic),
    }
  }

  /// A reserve of room in `lane` that never waits, read as [`reserve`](Self::reserve) reads it.
  #[expect(
    clippy::result_large_err,
    reason = "the refusal is the cold path, and its type is the public refusal"
  )]
  pub(crate) fn try_reserve(&self, lane: L) -> Result<InletPermit<'_, I, G, L, Y>, TryRefused> {
    if self.record.is_refusing() {
      return Err(TryRefused::Refused(self.refused()));
    }
    self
      .tx()
      .try_reserve(Band::Work(lane))
      .map(InletPermit::new)
      .map_err(|refused| match refused {
        TryReserveError::Full => TryRefused::Full,
        TryReserveError::Closed => TryRefused::Refused(self.refused()),
      })
  }

  /// Returns the recorded refusal if the team is currently refusing input, or `None` if open.
  pub(crate) fn refusal(&self) -> Option<Refused> {
    if self.record.is_refusing() {
      Some(self.refused())
    } else {
      None
    }
  }

  /// Starts an unpinned owned reserve on `lane` synchronously without polling it, for storage in
  /// a generation's request cell.
  ///
  /// The refusing flag is read before cloning `token`, so a refusing team does not bump its input
  /// count.
  pub(crate) fn start_reserve_owned(
    inlet: &Arc<Self>,
    lane: L,
    token: &Counted,
  ) -> Result<ServiceReserve<I, G, L, Y>, Box<Refused>> {
    if inlet.record.is_refusing() {
      return Err(Box::new(inlet.refused()));
    }
    let reserve = inlet.tx().reserve_owned(Band::Work(lane));
    Ok(ServiceReserve {
      reserve: Some(reserve),
      inlet: Some(Arc::clone(inlet)),
      token: Some(token.clone()),
    })
  }

  /// An owned reserve of room in `lane`, read as [`reserve`](Self::reserve) reads it, and let go
  /// as it lets its reserve go. The permit it answers carries `token`, a token of the team's input,
  /// which it lets go only after its send has returned, or its unused room was given back. It
  /// borrows nothing of its caller's.
  ///
  /// A poll of the channel's reserve that panics goes on through this one only once that reserve,
  /// the token and the inlet are let go, in that order, with no unwind in progress. This future may
  /// hold the last of the inlet, whose release lets the team's observer go: a future that is
  /// dropped inside the panic's unwind, as a runtime drops a task whose poll panicked, then holds
  /// none of them.
  #[expect(
    clippy::result_large_err,
    reason = "the refusal is the cold path, and its type is the public refusal"
  )]
  pub(crate) fn reserve_owned(
    inlet: &Arc<Self>,
    lane: L,
    token: Counted,
  ) -> impl Future<Output = Result<Owned<I, G, L, Y>, Refused>> + use<I, G, L, Y> {
    let inlet = Arc::clone(inlet);
    async move {
      if inlet.record.is_refusing() {
        return Err(inlet.refused());
      }
      let reserve = inlet.tx().reserve_owned(Band::Work(lane));
      match reserved(reserve).await {
        Ok(Ok(permit)) => Ok(Owned {
          permit: Held::new(permit),
          inlet,
          token,
        }),
        Ok(Err(fairlane::Closed)) => Err(inlet.refused()),
        Err(panic) => {
          drop(token);
          drop(inlet);
          resume_unwind(panic)
        }
      }
    }
  }

  /// Sends `item`, with `claim`, through `permit`: as [`send_with`](Self::send_with) sends it.
  #[expect(
    clippy::result_large_err,
    reason = "a send handed back is the cold path, and its type is the public one"
  )]
  pub(crate) fn send(
    &self,
    permit: InletPermit<'_, I, G, L, Y>,
    item: I,
    claim: G,
  ) -> Result<(), Returned<I, G>> {
    match self.send_with(item, claim, permit.into_permit(), send) {
      Ok(sent) => sent,
      // The permit gave its room back already, and this door holds nothing else of its own.
      Err(panic) => resume_unwind(panic),
    }
  }

  /// One send, through `permit`, by `commit`, which is `send` or `send_owned`. In order: where the
  /// quarantine is not empty, the body's fingerprint of `item`, under a catch, and the loss that
  /// blamed it, which refuses the item, and gives its room back; then the envelope, which reads the
  /// claim's origin; then the commit. An envelope that the channel refused is opened, and its guard
  /// hands the claim back unsettled, with the recorded refusal.
  ///
  /// A claim whose `origin`, or whose origin's clone, panics: the permit gives its room back,
  /// under a catch, since that drop wakes the reserve its room is granted to; and the panic is
  /// answered, for the caller to send on to the producer once it has let go of what it holds
  /// itself. So no other party's code runs on that panic's unwind.
  fn send_with<P>(
    &self,
    item: I,
    claim: G,
    permit: P,
    commit: impl FnOnce(P, Envelope<I, G>) -> Result<(), Envelope<I, G>>,
  ) -> Result<Result<(), Returned<I, G>>, Box<dyn Any + Send>> {
    if let Some(loss) = self.quarantined(&item) {
      // A permit's drop gives its room back, and wakes the reserve that room is granted to.
      discard(permit);
      return Ok(Err(Returned {
        item,
        claim,
        refused: Refused::Quarantined(loss),
      }));
    }
    // The closure makes the envelope alone, which lets go of what it was given before its panic
    // comes back here.
    let envelope = match catch_unwind(AssertUnwindSafe(|| Envelope::new(item, claim))) {
      Ok(envelope) => envelope,
      Err(panic) => {
        discard(permit);
        return Err(panic);
      }
    };
    Ok(commit(permit, envelope).map_err(|envelope| self.returned(envelope)))
  }

  /// The loss that blamed `item`'s fingerprint, where the quarantine holds one. The quarantine is
  /// read only where it is not empty. A fingerprint that panics is told to the observer, as a
  /// `Fingerprint`, and the item reads as one with no fingerprint.
  fn quarantined(&self, item: &I) -> Option<Loss> {
    if self.quarantine.is_empty() {
      return None;
    }
    // The closure reads the item alone, through the body's own code.
    match catch_unwind(AssertUnwindSafe(|| (self.fingerprint)(item))) {
      Ok(fingerprint) => fingerprint.and_then(|fingerprint| self.quarantine.blamed(&fingerprint)),
      Err(payload) => {
        let panicked = CallbackPanic::caught(CallbackKind::Fingerprint, payload);
        tell(self.observer(), &Event::CallbackPanicked(panicked));
        None
      }
    }
  }

  /// An envelope that the channel refused, opened: its item, and its claim, which its guard hands
  /// back unsettled, with the recorded refusal. What the guard's copy of the origin, or the
  /// member's, panicked with as it was let go is told to the observer.
  fn returned(&self, envelope: Envelope<I, G>) -> Returned<I, G> {
    let (item, guard, origin) = envelope.open();
    let mut caught = Vec::new();
    let claim = guard.into_claim(&mut caught);
    crate::claim::let_go(origin, CallbackKind::Drop, &mut caught);
    for caught in caught {
      let call = caught.call;
      let panicked = CallbackPanic::caught(call, caught.into_payload());
      tell(self.observer(), &Event::CallbackPanicked(panicked));
    }
    Returned {
      item,
      claim,
      refused: self.refused(),
    }
  }

  /// The recorded refusal, as a producer reads it. Where none is recorded, which no road of a team
  /// reaches, an aborting stop, and a debug build asserts.
  fn refused(&self) -> Refused {
    let refusal = self.record.refusal();
    debug_assert!(
      refusal.is_some(),
      "a team refuses a producer only once its refusal is recorded"
    );
    match refusal {
      Some(Unanswered::Stranded(death)) => Refused::Stranded(death),
      Some(Unanswered::Stopped(stopping)) => Refused::Stopped(stopping),
      Some(Unanswered::Displaced(displacement)) => Refused::Displaced(displacement),
      Some(Unanswered::Quarantined(loss)) => Refused::Quarantined(loss),
      Some(
        Unanswered::Blamed(_)
        | Unanswered::Faulted(_)
        | Unanswered::Forgotten
        | Unanswered::Withdrawn
        | Unanswered::Dropped,
      )
      | None => Refused::Stopped(Stopping::Aborting),
    }
  }

  /// The driver's `Refuse`, as a law makes it: every producer answers `outcome` from now on.
  #[cfg(test)]
  pub(crate) fn refuse(&self, outcome: Unanswered<core::convert::Infallible>) {
    self.record.refuse(outcome);
  }

  /// The driver's `Close`, and its frame's drop's: one door for the record and the channel. Where no
  /// refusal is recorded, it records an aborting stop FIRST; then it closes the channel, under a
  /// catch, since the close wakes every reserve and receive that waits. What a waker panicked with
  /// is told to the observer, as a `Waker`, and its payload goes into `payloads`, for the guard to
  /// let go: its drop is the caller's code, and may block. So does what the observer itself
  /// panicked with, as it heard that, and as it heard of its own panic.
  ///
  /// The channel's close runs every waker it owes, each under a catch of its own, and raises the
  /// first panic again once all have run: that payload alone reaches this door. Each later panic's
  /// payload the channel disposes of itself, as it catches it: its drop runs under a catch of its
  /// own, and so does the drop of each payload that a drop panics with in turn. So a later payload
  /// whose drop panics cannot unwind out of this door. A payload whose drop blocks holds this
  /// thread: that wait is the panicking code's own, and a waker that panics is outside its contract
  /// already.
  pub(crate) fn close(&self, payloads: &mut Vec<Box<dyn Any + Send>>) {
    self
      .record
      .refuse_where_none(Unanswered::Stopped(Stopping::Aborting));
    // The closure closes the channel alone: a waker that unwinds leaves its close done.
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| self.tx().close())) {
      let panicked = CallbackPanic::read(CallbackKind::Waker, &*payload);
      payloads.push(payload);
      tell_keeping(
        self.observer(),
        &Event::CallbackPanicked(panicked),
        payloads,
      );
    }
  }
}

/// One of the channel's reserves, driven to its answer, and held from the moment this is made.
/// Dropped before it answers, polled or not, the reserve is let go in its place, under a catch, and
/// what its drop panicked with is discarded.
///
/// Each poll of it is made under a catch. A poll that panics, as one does where the clone of the
/// producer's new waker panics while the reserve registers it, leaves the reserve in its place,
/// still holding the waker it registered before: the reserve, and that waker with it, are let go
/// once the catch is left, with no unwind in progress, and then the poll answers that panic. Its
/// caller lets go of what it holds itself, and only then sends the panic on.
fn reserved<F: Future>(reserve: F) -> impl Future<Output = Result<F::Output, Box<dyn Any + Send>>> {
  let reserve = Held::new(reserve);
  async move {
    let reserve = pin!(reserve.into_inner());
    let mut reserve = Pinned::new(reserve);
    poll_fn(|cx| {
      // The closure polls the pinned reserve alone: a poll that unwinds leaves it in its place.
      let polled = catch_unwind(AssertUnwindSafe(|| {
        reserve.future().map(|future| future.poll(cx))
      }));
      match polled {
        Ok(Some(poll)) => poll.map(Ok),
        Ok(None) => Poll::Pending,
        Err(payload) => {
          reserve.let_go();
          Poll::Ready(Err(payload))
        }
      }
    })
    .await
  }
}

type BandedReserve<I, G, L, Y> = ReserveOwned<Banded<I, G, L>, Band<L>, Y>;

/// Outcome of polling [`ServiceReserve`]: a granted owned permit, or the team's refusal.
type ReserveGrant<I, G, L, Y> = Result<Owned<I, G, L, Y>, Box<Refused>>;

/// Team-policy owned service reserve returned by [`Producer::start_reserve_owned`].
pub(crate) type TeamReserve<I, G, L> = ServiceReserve<I, G, L, TeamPolicy<Band<L>>>;

/// An unpinned owned reserve on a team's inlet, created synchronously under a service cell's lock
/// and parked in a generation's request cell between polls.
///
/// Releasing it via [`ReleaseReserve::release`] drops the channel reserve first while the inlet
/// still holds a sender clone (so leaving the reserve cannot close the channel during a waker
/// unwind), catches any waker panic under [`CallbackKind::Waker`], and then releases its input
/// token and inlet. Dropping it directly runs the same order under silent catches, never unwinding.
pub(crate) struct ServiceReserve<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> {
  reserve: Option<BandedReserve<I, G, L, Y>>,
  inlet: Option<Arc<Inlet<I, G, L, Y>>>,
  token: Option<Counted>,
}

impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> ServiceReserve<I, G, L, Y> {
  /// Polls the channel reserve once.
  ///
  /// The caller must wrap this poll in a catch so that if a waker clone or drop inside the channel
  /// unwinds, the reserve stays intact for [`ReleaseReserve::release`] outside the unwind.
  pub(crate) fn poll(
    &mut self,
    cx: &mut Context<'_>,
    caught: &mut Vec<Caught>,
  ) -> Poll<ReserveGrant<I, G, L, Y>> {
    let Some(reserve) = self.reserve.as_mut() else {
      return Poll::Ready(Err(Box::new(Refused::Stopped(Stopping::Aborting))));
    };
    match Pin::new(reserve).poll(cx) {
      Poll::Pending => Poll::Pending,
      Poll::Ready(Ok(permit)) => {
        let _ = self.reserve.take();
        let Some(inlet) = self.inlet.take() else {
          discard(permit);
          drop(self.token.take());
          return Poll::Ready(Err(Box::new(Refused::Stopped(Stopping::Aborting))));
        };
        let Some(token) = self.token.take() else {
          discard(permit);
          discard(inlet);
          return Poll::Ready(Err(Box::new(Refused::Stopped(Stopping::Aborting))));
        };
        Poll::Ready(Ok(Owned {
          permit: Held::new(permit),
          inlet,
          token,
        }))
      }
      Poll::Ready(Err(fairlane::Closed)) => {
        let refused = self
          .inlet
          .as_ref()
          .map_or(Refused::Stopped(Stopping::Aborting), |inlet| {
            inlet.refused()
          });
        if let Some(reserve) = self.reserve.take() {
          let_go(reserve, CallbackKind::Waker, caught);
        }
        drop(self.token.take());
        if let Some(inlet) = self.inlet.take() {
          let_go(inlet, CallbackKind::Drop, caught);
        }
        Poll::Ready(Err(Box::new(refused)))
      }
    }
  }
}

impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> ReleaseReserve for ServiceReserve<I, G, L, Y> {
  fn release(mut self, caught: &mut Vec<Caught>) {
    // Drop the channel reserve while `inlet` still holds a sender clone so leaving the reserve
    // cannot close the channel during a waker unwind.
    if let Some(reserve) = self.reserve.take() {
      let_go(reserve, CallbackKind::Waker, caught);
    }
    drop(self.token.take());
    if let Some(inlet) = self.inlet.take() {
      let_go(inlet, CallbackKind::Drop, caught);
    }
  }
}

impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> Drop for ServiceReserve<I, G, L, Y> {
  /// Never unwinds: drops the channel reserve while the inlet still holds a sender clone, then
  /// drops the input token and inlet under catches.
  fn drop(&mut self) {
    if let Some(reserve) = self.reserve.take() {
      discard(reserve);
    }
    drop(self.token.take());
    if let Some(inlet) = self.inlet.take() {
      discard(inlet);
    }
  }
}

/// An owned permit of a team's channel, which carries a token of the team's input: the token is
/// let go only after the permit's send has returned, so that the end of input cannot close the
/// channel under that send.
///
/// A permit that is dropped unsent gives its room back under a catch, as a quarantined item's
/// permit does: its drop wakes the reserve that the room is granted to, whose waker is not the
/// crate's own code. Then the inlet goes, whose own sender and observer are held so that their
/// release never unwinds; then the token. What a drop panicked with is let go inline.
pub(crate) struct Owned<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> {
  /// The permit, until its send takes it.
  permit: Held<InletOwnedPermit<I, G, L, Y>>,
  inlet: Arc<Inlet<I, G, L, Y>>,
  token: Counted,
}

impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> Owned<I, G, L, Y> {
  /// Sends `item`, with `claim`, as the inlet's send does; then lets the token go, and then the
  /// inlet.
  ///
  /// Where the claim's `origin`, or its clone, panics, the permit gives its room back, and then the
  /// token and the inlet go, with no unwind in progress; only then does the panic go on. The inlet
  /// may be the last, and its release lets the team's observer go: no drop of a caller's runs
  /// inside that unwind.
  #[expect(
    clippy::result_large_err,
    reason = "a send handed back is the cold path, and its type is the public one"
  )]
  pub(crate) fn send(self, item: I, claim: G) -> Result<(), Returned<I, G>> {
    let Self {
      permit,
      inlet,
      token,
    } = self;
    let permit = permit
      .into_inner()
      .expect("an owned permit holds its permit until its send");
    let sent = inlet.send_with(item, claim, permit, send_owned);
    // The token goes once the send has returned, and the inlet after it, both before a panic of
    // the claim's goes on.
    drop(token);
    drop(inlet);
    match sent {
      Ok(sent) => sent,
      Err(panic) => resume_unwind(panic),
    }
  }
}

#[cfg(feature = "serde")]
mod serde_impls;

type PooledSender<I, G, L> = Sender<Banded<I, G, L>, Band<L>, TeamPolicy<Band<L>>>;

/// Channel halves and live policy produced by the single pooled-team channel constructor.
type PooledChannel<I, G, L> = (
  PooledSender<I, G, L>,
  Receiver<Banded<I, G, L>, Band<L>, TeamPolicy<Band<L>>>,
  TeamPolicy<Band<L>>,
);

/// The one constructor of a pooled team's channel, over `options` and `clock`.
fn make_channel<I, G: Claim, L: TeamLane>(
  options: &Resolved<L>,
  clock: TeamClock,
) -> Result<PooledChannel<I, G, L>, Malformed> {
  let policy = TeamPolicy::new(
    clock,
    |band| match band {
      Band::Wake | Band::Suspect => None,
      Band::Work(lane) => options.pass_limit(lane),
    },
    |band| match band {
      Band::Wake | Band::Suspect => None,
      Band::Work(lane) => options.max_wait(lane),
    },
  );
  let (tx, rx) = fairlane::channel_with(options.bands().clone(), policy.clone())?;
  Ok((tx, rx, policy))
}

/// Type-erased snapshot handle over a pooled team's channel sender.
struct PooledChannelView<I, G: Claim, L: TeamLane> {
  tx: Held<PooledSender<I, G, L>>,
}

impl<I: Send + 'static, G: Claim, L: TeamLane> ChannelSnapshot for PooledChannelView<I, G, L> {
  fn snapshot(&self) -> (usize, Vec<LaneReading>) {
    let Some(tx) = self.tx.get() else {
      return (0, Vec::new());
    };
    let snap = tx.snapshot();
    let suspects = snap.queued(Band::Suspect);
    let mut lanes = Vec::with_capacity(L::N::USIZE);
    for index in 0..L::N::USIZE {
      if let Some(lane) = L::from_index(index) {
        let band = Band::Work(lane);
        lanes.push(LaneReading {
          name: lane.as_str(),
          index,
          queued: snap.queued(band),
          reserved: snap.reserved(band),
          remaining: snap.remaining(band),
          senders_waiting: snap.senders_waiting(band),
        });
      }
    }
    (suspects, lanes)
  }
}

/// Raises an aborting stop with no grace if a launch future is dropped while still pending.
struct LaunchGuard {
  record: Arc<Record>,
  armed: bool,
}

impl Drop for LaunchGuard {
  fn drop(&mut self) {
    if self.armed {
      self.record.stop.raise(Raised {
        stopping: Stopping::Aborting,
        limit: None,
        grace: None,
      });
    }
  }
}

/// Closes the team's service cell if a launch is cancelled or fails before staffing.
struct LaunchServicesGuard {
  services: Arc<crate::requests::ServiceCell>,
  armed: bool,
}

impl Drop for LaunchServicesGuard {
  fn drop(&mut self) {
    if self.armed {
      // Handles on other teams' inputs: their tokens are owed now, and not at the next sample.
      self.services.close();
    }
  }
}

/// Handle for changing a running pooled team's live options, including its per-lane batch caps
/// and starvation policy.
///
/// A team's own number is read at its next sample; a batch cap at each member's next take; a
/// pass limit and a longest wait by the channel's policy, where a choice made during a change
/// may read some lanes' old numbers. This handle is not a producer and does not hold the team's
/// input open.
pub struct LiveOptions<L: TeamLane> {
  live: crate::LiveOptions,
  caps: Arc<Caps<L>>,
  ceilings: PerLane<NonZeroUsize, L>,
  policy: TeamPolicy<Band<L>>,
}

impl<L: TeamLane> LiveOptions<L> {
  /// Sets the consecutive losses at which a member retires, read at the next sample.
  pub fn set_restart_limit(&self, limit: u32) {
    self.live.set_restart_limit(limit);
  }

  /// Sets the wait before the second rebuild in a row, read at the next sample.
  pub fn set_backoff(&self, backoff: Duration) {
    self.live.set_backoff(backoff);
  }

  /// Sets the longest wait before a rebuild, read at the next sample.
  pub fn set_max_backoff(&self, max_backoff: Duration) {
    self.live.set_max_backoff(max_backoff);
  }

  /// Sets how long a member may be silent before a stall notice is reported, or disables the
  /// notice with `None`, read at the next sample.
  pub fn set_stall_notice(&self, notice: Option<Duration>) {
    self.live.set_stall_notice(notice);
  }

  /// Writes the live tier's stall timeout, read at the next sample.
  pub fn set_stall_timeout(&self, timeout: Limit) {
    self.live.set_stall_timeout(timeout);
  }

  /// Clears the live tier's stall timeout so the highest lower tier stands again, read at the
  /// next sample.
  pub fn clear_stall_timeout(&self) {
    self.live.clear_stall_timeout();
  }

  /// Writes the live tier's build timeout, read at the next sample.
  pub fn set_build_timeout(&self, timeout: Limit) {
    self.live.set_build_timeout(timeout);
  }

  /// Clears the live tier's build timeout so the highest lower tier stands again, read at the
  /// next sample.
  pub fn clear_build_timeout(&self) {
    self.live.clear_build_timeout();
  }

  /// Sets `lane`'s batch cap to `cap`, read at each member's next take.
  ///
  /// # Errors
  ///
  /// [`AboveCeiling`], if `cap` exceeds the batch ceiling resolved for `lane`.
  pub fn set_batch(&self, lane: L, cap: NonZeroUsize) -> Result<(), AboveCeiling> {
    let ceiling = *self.ceilings.get(lane);
    if let Some(above) = AboveCeiling::new(lane.index(), cap, ceiling) {
      return Err(above);
    }
    self.caps.set(lane, cap);
    Ok(())
  }

  /// Sets `lane`'s pass limit in the channel's starvation policy (`None` removes the limit).
  ///
  /// A choice made during a change may read some lanes' old numbers.
  pub fn set_pass_limit(&self, lane: L, limit: Option<NonZeroU32>) {
    self.policy.set_pass_limit(Band::Work(lane), limit);
  }

  /// Sets `lane`'s longest wait in the channel's starvation policy (`None` removes the limit).
  ///
  /// A choice made during a change may read some lanes' old numbers.
  pub fn set_max_wait(&self, lane: L, max_wait: Option<Duration>) {
    self.policy.set_max_wait(Band::Work(lane), max_wait);
  }
}

impl<L: TeamLane> Clone for LiveOptions<L> {
  fn clone(&self) -> Self {
    Self {
      live: self.live.clone(),
      caps: Arc::clone(&self.caps),
      ceilings: self.ceilings.clone(),
      policy: self.policy.clone(),
    }
  }
}

impl<L: TeamLane> fmt::Debug for LiveOptions<L> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("LiveOptions").finish_non_exhaustive()
  }
}

/// The way items enter a pooled team.
///
/// Cloning shares the same queue and keeps the team's input open until the last producer and the
/// last owned permit have been dropped.
///
/// # Wakers, payloads and lanes: the contract of a team
///
/// A team has no executor of its own. Whoever waits on it is woken on whichever thread makes its
/// capacity, or closes its lane: a member's, inside a take; the team's supervisor's task; or
/// another caller's, which lets its own reserve go. So this contract binds every caller of a
/// producer, of [`Requests`](crate::Requests), and of a [`Team`]. It is `resident`'s own, and a
/// part of what the crate asks of all [caller code](crate#caller-code). It includes `fairlane`'s,
/// and is stricter than it in the first clause:
///
/// - the `Waker` of a task that waits here must not panic, must not block beyond a brief wait that
///   needs no other party (as std's `Thread::unpark` may wait for its thread to reach its park),
///   and must not call into a team or a channel, from `wake`, `wake_by_ref`, `clone` or `drop`: no
///   door of a producer, a permit, [`Requests`](crate::Requests), or `Team`, no operation of a
///   `fairlane` channel, and no drop of a handle or a future of either;
/// - an item's `Drop` and a claim's must not block on anyone who waits on the same team. One that
///   panics is caught by the team. Where the team lets the item go, the observer hears
///   [`Event::CallbackPanicked`]. Where a channel's teardown drops it, the panic is disposed of:
///   so no item of a team's unwinds out of a teardown, and a second such panic cannot abort the
///   process;
/// - a lane vocabulary's methods are pure, and do not block: they run under a channel's choice
///   lock, where one that blocks holds every receive of that channel, and so every member of a
///   pooled team;
/// - a wait of the caller's own that is woken must be polled promptly, or dropped: a `reserve` or
///   [`Requests::call`](crate::Requests::call) that is woken and left unpolled keeps the unit it
///   was granted, and holds back the lane's other producers until it is polled or dropped. A
///   member's own such wait is passed on by the team. A caller's is the caller's.
///
/// A breach loses no item, and no unit of capacity. A waker that panics is caught where the team
/// runs it, and the observer hears [`Event::CallbackPanicked`]. A waker that blocks for good holds
/// the thread that runs it. On a member, inside a take, that take's batch and the wakes it staged
/// after that waker wait with it, and nothing else does. On the team's supervisor, every decision
/// of the team waits.
pub struct Producer<I, G: Claim, L: TeamLane> {
  inlet: Arc<Inlet<I, G, L, TeamPolicy<Band<L>>>>,
  token: Counted,
  caps: Arc<Caps<L>>,
  ceilings: PerLane<NonZeroUsize, L>,
  policy: TeamPolicy<Band<L>>,
}

impl<I, G: Claim, L: TeamLane> Producer<I, G, L> {
  /// Reserves one unit of capacity in `lane`, waiting until room is available or the team refuses.
  ///
  /// # Errors
  ///
  /// [`Refused`], where the team is stopping or has died.
  #[expect(
    clippy::result_large_err,
    reason = "the refusal is the cold path, and its type is the public refusal"
  )]
  pub async fn reserve(&self, lane: L) -> Result<crate::Permit<'_, I, G, L>, Refused> {
    let permit = self.inlet.reserve(lane).await?;
    Ok(crate::Permit::new(&self.inlet, permit))
  }

  /// Reserves one unit of capacity in `lane` without waiting.
  ///
  /// # Errors
  ///
  /// [`TryRefused::Full`] where `lane` has no room now, or [`TryRefused::Refused`] where the team
  /// is stopping or has died.
  #[expect(
    clippy::result_large_err,
    reason = "the refusal is the cold path, and its type is the public refusal"
  )]
  pub fn try_reserve(&self, lane: L) -> Result<crate::Permit<'_, I, G, L>, TryRefused> {
    let permit = self.inlet.try_reserve(lane)?;
    Ok(crate::Permit::new(&self.inlet, permit))
  }

  /// Reserves an owned unit of capacity in `lane` whose future does not borrow `self`.
  ///
  /// Keeps the team's input open while the reserve is pending and until the returned
  /// [`OwnedPermit`](crate::OwnedPermit) is sent or dropped.
  ///
  /// # Errors
  ///
  /// [`Refused`], where the team is stopping or has died.
  #[expect(
    clippy::result_large_err,
    reason = "the refusal is the cold path, and its type is the public refusal"
  )]
  pub fn reserve_owned(
    &self,
    lane: L,
  ) -> impl Future<Output = Result<crate::OwnedPermit<I, G, L>, Refused>> + use<I, G, L> {
    let reserve = Inlet::reserve_owned(&self.inlet, lane, self.token.clone());
    async move {
      let owned = reserve.await?;
      Ok(crate::OwnedPermit::new(owned))
    }
  }

  /// Returns the team's current refusal if it is refusing input, or `None` if open.
  pub(crate) fn refusal(&self) -> Option<Refused> {
    self.inlet.refusal()
  }

  /// Starts an unpinned owned reserve on `lane` synchronously for storage in a request cell.
  pub(crate) fn start_reserve_owned(&self, lane: L) -> Result<TeamReserve<I, G, L>, Box<Refused>> {
    Inlet::start_reserve_owned(&self.inlet, lane, &self.token)
  }

  /// Returns a handle for changing this team's live options, including its per-lane batch caps
  /// and starvation policy.
  ///
  /// The returned handle does not hold the team's input open.
  pub fn live(&self) -> LiveOptions<L> {
    LiveOptions {
      live: crate::LiveOptions::new(Arc::clone(self.inlet.record())),
      caps: Arc::clone(&self.caps),
      ceilings: self.ceilings.clone(),
      policy: self.policy.clone(),
    }
  }
}

impl<I, G: Claim, L: TeamLane> Clone for Producer<I, G, L> {
  fn clone(&self) -> Self {
    Self {
      inlet: Arc::clone(&self.inlet),
      token: self.token.clone(),
      caps: Arc::clone(&self.caps),
      ceilings: self.ceilings.clone(),
      policy: self.policy.clone(),
    }
  }
}

impl<I, G: Claim, L: TeamLane> fmt::Debug for Producer<I, G, L> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Producer").finish_non_exhaustive()
  }
}

/// Launches a pooled team of resident OS threads over one shared multi-lane queue.
///
/// Resolves once every member's first state stands, or the launch is refused. Where the build
/// timeout is [`Limit::Unlimited`], a first build that never returns means this future never
/// resolves. A launch whose runtime drops the team's supervisor before the launch completes is
/// refused as well.
///
/// Dropping the future while the launch is in flight raises an aborting stop with no grace, which
/// the team reads at its next sample; a first build that has begun is not interrupted. What the
/// future still holds of the caller's is let go under a catch: `parts`, where it was never polled;
/// a refusal that nobody took, with its build's error; and the waker it was last polled with. A
/// panic there has nobody to tell, and is disposed of.
///
/// # Errors
///
/// [`Unstaffed`], carrying [`LaunchFailure::Queue`] if the team's channel could not be created, or
/// [`LaunchFailure::Member`] naming the lowest member whose first state did not stand.
pub async fn threads<R, B, G, D, Obs, L>(
  runtime: R,
  options: Resolved<L>,
  parts: Parts<B, D, Obs>,
) -> Result<Staffed<Producer<<B::State as Work>::Item, G, L>>, Unstaffed<B::Error>>
where
  R: RuntimeLite,
  B: Build,
  B::State: Work<Stream = ()>,
  G: Claim<Answer = <B::State as Work>::Answer, Fault = <B::State as Work>::Fault>,
  D: Downstream<G::Origin, <B::State as Work>::Output>,
  Obs: Observer,
  L: TeamLane,
  <B::State as Work>::Item: Send + 'static,
  <B::State as Work>::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
{
  launch::<R, ThreadMode<B>, <B::State as Work>::Item, G, D, Obs, L>(runtime, options, parts).await
}

/// Launches a pooled team of runtime tasks over one shared multi-lane queue.
///
/// Resolves once every member's first state stands, or the launch is refused. Where the build
/// timeout is [`Limit::Unlimited`], a first build that never returns means this future never
/// resolves. A launch whose runtime drops the team's supervisor before the launch completes is
/// refused as well.
///
/// A body that computes without awaiting holds its runtime's worker; on a runtime of one thread it
/// holds the team's supervisor too, and a member that never yields is then never named.
///
/// A member that is given up is cancelled by its runtime's `abort`, on the team's supervisor's
/// task: a runtime that drops a parked future there at once runs that member's destructors on it.
///
/// Dropping the future while the launch is in flight raises an aborting stop with no grace, which
/// the team reads at its next sample. Until that sample a first build goes on; at that sample its
/// task is aborted. What the future still holds of the caller's is let go under a catch: `parts`,
/// where it was never polled; a refusal that nobody took, with its build's error; and the waker it
/// was last polled with. A panic there has nobody to tell, and is disposed of.
///
/// # Errors
///
/// [`Unstaffed`], carrying [`LaunchFailure::Queue`] if the team's channel could not be created, or
/// [`LaunchFailure::Member`] naming the lowest member whose first state did not stand.
pub async fn tasks<R, B, G, D, Obs, L>(
  runtime: R,
  options: Resolved<L>,
  parts: Parts<B, D, Obs>,
) -> Result<Staffed<Producer<<B::State as AsyncWork>::Item, G, L>>, Unstaffed<B::Error>>
where
  R: RuntimeLite,
  B: AsyncBuild,
  B::State: AsyncWork<Stream = ()>,
  G: Claim<Answer = <B::State as AsyncWork>::Answer, Fault = <B::State as AsyncWork>::Fault>,
  D: Downstream<G::Origin, <B::State as AsyncWork>::Output>,
  Obs: Observer,
  L: TeamLane,
  <B::State as AsyncWork>::Item: Send + Sync + 'static,
  <B::State as AsyncWork>::Fault: fmt::Display + Send + Sync,
  B::Error: fmt::Display + Send + 'static,
{
  launch::<R, TaskMode<B>, <B::State as AsyncWork>::Item, G, D, Obs, L>(runtime, options, parts)
    .await
}

/// What a launch finds of a part that it took before: none, since it takes each once.
const PART_TAKEN: &str = "a launch takes each of its parts once";

/// A pooled team's ways, over the crate's own policy.
type TeamPool<I, G, L> = Pool<I, G, L, TeamPolicy<Band<L>>>;

async fn launch<R, M, I, G, D, Obs, L>(
  runtime: R,
  options: Resolved<L>,
  mut parts: Parts<M::Build, D, Obs>,
) -> Result<Staffed<Producer<I, G, L>>, Unstaffed<M::Error>>
where
  R: RuntimeLite,
  M: DriverMode<TeamPool<I, G, L>> + 'static,
  I: Send + 'static,
  G: Claim,
  D: Downstream<G::Origin, M::Output>,
  Obs: Observer,
  L: TeamLane,
{
  let _ = runtime;
  #[cfg(feature = "test-util")]
  let team_clock = parts
    .clock
    .take()
    .map_or_else(TeamClock::monotonic, TeamClock::manual);
  #[cfg(not(feature = "test-util"))]
  let team_clock = TeamClock::monotonic();

  let Ok((tx, rx, policy)) = make_channel::<I, G, L>(&options, team_clock) else {
    return Err(Unstaffed::new(LaunchFailure::Queue));
  };

  let (record, first_token) = Record::new();
  let quarantine = Arc::new(Quarantine::new(options.quarantine()));
  let caps = Arc::new(Caps::new(&options));
  let ceilings = PerLane::from_fn(|lane| options.batch_ceiling(lane));
  // From here on each part is taken out of its place where its next holder takes it in.
  let observer: std::sync::Arc<dyn Observer> =
    std::sync::Arc::new(parts.observer.take().expect(PART_TAKEN));
  let inlet = Arc::new(Inlet::new(
    tx.clone(),
    Arc::clone(&record),
    Arc::clone(&quarantine),
    M::fingerprint,
    std::sync::Arc::clone(&observer),
  ));
  let channel_view: std::sync::Arc<dyn ChannelSnapshot> = std::sync::Arc::new(PooledChannelView {
    tx: Held::new(tx.clone()),
  });

  let late = Arc::new(LateMarks::new());
  let lends = Arc::new(LateLends::new());
  let flusher = Arc::new(Flusher::new());
  let services = Arc::new(mem::take(&mut parts.services).build());
  let finished = Arc::new(Finished::new());
  let (facts_tx, facts_rx) = mpsc::unbounded();
  let (launch_tx, launch_rx) = oneshot::channel();
  // Held: dropped while the launch is pending, it lets this caller's waker go under a catch.
  let mut launch_rx = Held::new(launch_rx);
  let (shutdown_tx, shutdown_rx) = oneshot::channel();

  let width = options.width();
  let launch_slots: Vec<Arc<LaunchSlot<M::Error>>> =
    (0..width.get()).map(|_| LaunchSlot::new()).collect();
  let launch_instant = <R::Instant as agnostic_lite::time::Instant>::now();
  let (supervisor, initial_actions) =
    Supervisor::launch(options.team(), width, M::kind(), Moment::from_nanos(0));
  record.publish(|published| {
    *published = Published::initial(
      width.get(),
      supervisor.stall_timeout(),
      supervisor.build_timeout(),
    );
  });

  let frame = FrameGuard {
    active: true,
    services: Arc::clone(&services),
    record: Arc::clone(&record),
    finished,
    stops: (0..width.get()).map(|_| None).collect(),
    member_handles: (0..width.get()).map(|_| None).collect(),
    flusher_handle: None,
    shutdown_tx: Some(shutdown_tx),
    launch_tx: Some(launch_tx),
    launch_slots,
  };
  let driver = Driver::<R, M, TeamPool<I, G, L>, D>::new(DriverConfig {
    launch: launch_instant,
    team_options: options.team().clone(),
    supervisor,
    initial_actions,
    facts_tx,
    facts_rx,
    way: Pool::new(tx, rx, Arc::clone(&caps), Arc::clone(&inlet)),
    quarantine: Arc::clone(&quarantine),
    record: Arc::clone(&record),
    late,
    lends,
    flusher,
    services: Arc::clone(&services),
    driver_clone: parts.downstream.take().expect(PART_TAKEN),
    build: std::sync::Arc::new(parts.build.take().expect(PART_TAKEN)),
    observer,
    #[cfg(all(feature = "test-util", not(loom)))]
    stepper: parts.stepper.take(),
    #[cfg(feature = "replay")]
    tape: parts.tape.take(),
    mode: PhantomData,
  });

  let mut services_guard = LaunchServicesGuard {
    services,
    armed: true,
  };
  let mut launch_guard = LaunchGuard {
    record: Arc::clone(&record),
    armed: true,
  };

  let supervisor_future = Driver::run_framed(FramedDriver { frame, driver });
  // The closure submits the supervisor task alone; if it panics, `FramedDriver` drops and cancels
  // `launch_tx`. If `detach()` panics after submission, `launch_guard` stays armed and raises an
  // aborting stop so the running supervisor shuts down cleanly.
  match catch_unwind(AssertUnwindSafe(move || R::spawn(supervisor_future))) {
    Ok(handle) => {
      if let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.detach())) {
        dispose(payload);
        return Err(supervisor_dropped_error(&record));
      }
    }
    Err(payload) => {
      dispose(payload);
      launch_guard.armed = false;
      return Err(supervisor_dropped_error(&record));
    }
  }

  let result = match launch_rx.get_mut() {
    Some(launch_rx) => launch_rx.await,
    None => Err(oneshot::Canceled),
  };
  launch_guard.armed = false;

  match result {
    Ok(Ok(())) => {
      services_guard.armed = false;
      let team = Team::new(record, quarantine, shutdown_rx, channel_view);
      let producer = Producer {
        inlet,
        token: first_token,
        caps,
        ceilings,
        policy,
      };
      Ok(Staffed { team, producer })
    }
    Ok(Err(unstaffed)) => Err(
      unstaffed
        .into_inner()
        .unwrap_or_else(|| supervisor_dropped_error(&record)),
    ),
    Err(_) => Err(supervisor_dropped_error(&record)),
  }
}

/// Builds the typed launch failure reported when the supervisor task cannot be started or is
/// dropped by its runtime before answering the launch.
fn supervisor_dropped_error<E>(record: &Record) -> Unstaffed<E> {
  let index = record.first_unbuilt_member();
  let error = std::io::Error::other("the runtime dropped the team's supervisor");
  Unstaffed::new(LaunchFailure::Member(MemberFailure::new(
    index,
    BuildFailure::Thread(error),
  )))
}

#[cfg(test)]
mod tests;
