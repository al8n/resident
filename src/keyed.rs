//! A keyed team: each stream belongs to one member at a time.

use core::{
  fmt,
  hash::Hash,
  num::{NonZeroU32, NonZeroUsize},
  time::Duration,
};

use agnostic_lite::RuntimeLite;
use fairlane::{Lane, LaneOptions, Malformed, PerLane};
use hybrid_array::Array;

use crate::{
  AsyncBuild, AsyncWork, Build, Claim, DEFAULT_RELEASED_SCOPES, Downstream, Effective,
  LaunchFailure, Limit, Machine, Observer, Parts, ResolveError, Staffed, TeamLane, TeamOptions,
  Unstaffed, Work,
  between::{Lifts, Straight},
  body::Works,
  driver::{DriverMode, TaskMode, ThreadMode},
  entry::Queue,
  event::observed,
  held::Held,
  intake::Intake,
  launch::{BuiltChannel, LaunchParts, PART_TAKEN},
  lists::Row,
  policy::TeamPolicy,
  streams::MobilityKind,
  sync::Arc,
  table::{Shape, StreamTable},
  team::ChannelSnapshot,
};

pub use address::Address;
pub use partitioner::{Members, Mobility, Movable, Partitioner, Pinned, Placer, Pull};
pub use producer::{LiveOptions, Producer};

mod address;
pub(crate) mod intake;
pub(crate) mod partitioner;
pub(crate) mod producer;
pub(crate) mod ways;

/// A keyed team's options: what every team has, how many items one stream may hold in each lane,
/// how many streams may hold a queue at once, how many released scopes are remembered, and each
/// lane's pass limit and longest wait.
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
/// and so is `depth`: `fairlane`'s map of each lane's depth under the lane's name, which names
/// every lane. `max_streams` is a number above zero, or the word `unlimited`, its default.
/// `released_scopes` is a number, zero among them. `pass_limit` and `max_wait` are lane tables, as a
/// pooled team's are. A `null` is refused by name, and so is an unknown field: `window` among them,
/// which is a pipelined team's; but inside `depth` each value is `fairlane`'s to read. Every field
/// is written, with every lane.
///
/// In TOML, `max_streams` and `released_scopes` stand above the first table header. Written below
/// `[depth]`, either is that table's, and is refused there as an unknown lane.
///
/// Reading builds the options through [`new`](Self::new), and puts each value of a lane table at
/// the position whose lane bears its name, as `fairlane` reads `depth`: it reads no lane's own
/// index. So it panics only where `new` does, for a hand-written vocabulary that breaks `Lane`'s
/// contract, and a vocabulary whose index does not round-trip is read, for
/// [`resolve`](Self::resolve) to refuse.
///
/// ```toml
/// max_streams = 256
/// released_scopes = 4096
///
/// [team]
/// width = { cores = { per = 2, at_most = 4 } }
/// stall_timeout = "5m"
/// build_timeout = "2m"
///
/// [depth]
/// interactive = 8
/// batch = 64
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options<L: TeamLane> {
  team: TeamOptions,
  depth: PerLane<NonZeroUsize, L>,
  max_streams: Option<NonZeroUsize>,
  released_scopes: usize,
  pass_limit: PerLane<Option<NonZeroU32>, L>,
  max_wait: PerLane<Option<Duration>, L>,
}

impl<L: TeamLane> Options<L> {
  /// A keyed team's options: `team`, and each lane's `depth`, which is required.
  ///
  /// No most streams is written, and [`DEFAULT_RELEASED_SCOPES`] released scopes are remembered.
  /// Each lane's pass limit and longest wait are `fairlane`'s own defaults.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `from_index` is not `Some` below its count, which
  /// breaks the trait's contract: the tables are built through [`PerLane::from_fn`].
  pub fn new(team: TeamOptions, depth: PerLane<NonZeroUsize, L>) -> Self {
    Self {
      team,
      depth,
      max_streams: None,
      released_scopes: DEFAULT_RELEASED_SCOPES,
      pass_limit: PerLane::from_fn(|_| Some(fairlane::DEFAULT_PASS_LIMIT)),
      max_wait: PerLane::from_fn(|_| Some(fairlane::DEFAULT_MAX_WAIT)),
    }
  }

  /// These options, resolved against `machine`: the width is read once; the vocabulary is checked
  /// as `fairlane` checks a channel's, with a channel of this vocabulary's lanes, one unit each;
  /// and each lane's stream queue is made once, at its depth, for an item of no size, and let go.
  ///
  /// # Errors
  ///
  /// [`ResolveError`], by name: a width past the most members a team can number; a sample period
  /// of zero, or longer than a team's clock counts; the vocabulary as `fairlane` refuses it, with
  /// no lane, an index that does not round-trip, an express lane behind one that is not, or more
  /// than 256 lanes; and a depth that no ring can hold, under the index of the lane whose depth it
  /// is.
  ///
  /// # Panics
  ///
  /// Only for a hand-written [`Lane`] whose `from_index` is not `Some` below its count, which
  /// breaks the trait's contract: the vocabulary is probed through [`PerLane::from_fn`].
  pub fn resolve(&self, machine: &Machine) -> Result<Resolved<L>, ResolveError> {
    let width = self.team.width().resolve(machine)?;
    self.team.check_sample_period()?;
    // A stream's queue has one lane, and never reads the vocabulary: a channel of its lanes does.
    let vocabulary = fairlane::Options::<L>::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
    fairlane::channel::<(), L>(vocabulary).map_err(ResolveError::Lanes)?;
    for (lane, &depth) in self.depth.iter() {
      fairlane::bounded::<()>(depth)
        .map_err(|refused| ResolveError::Lanes(depth_refusal(lane, refused)))?;
    }
    Ok(Resolved {
      options: self.clone(),
      width,
    })
  }

  /// What the team has as every team does.
  pub const fn team(&self) -> &TeamOptions {
    &self.team
  }

  /// How many items one stream may hold that was opened in `lane`: every item of the stream counts,
  /// whatever lane its own reserve names.
  pub fn depth(&self, lane: L) -> NonZeroUsize {
    *self.depth.get(lane)
  }

  /// How many streams may hold a queue at once; `None`, the default, sets no most.
  pub const fn max_streams(&self) -> Option<NonZeroUsize> {
    self.max_streams
  }

  /// The same options, with `max_streams` streams at most; `None` sets no most.
  #[must_use]
  pub fn with_max_streams(mut self, max_streams: Option<NonZeroUsize>) -> Self {
    self.max_streams = max_streams;
    self
  }

  /// How many released scopes the team remembers. [`DEFAULT_RELEASED_SCOPES`] by default.
  pub const fn released_scopes(&self) -> usize {
    self.released_scopes
  }

  /// The same options, with the newest `released_scopes` released scopes remembered.
  ///
  /// An item that comes under a remembered scope is refused, whatever its key: as
  /// [`Superseded`](crate::Displacement::Superseded) where its key's latest scope is a later one,
  /// and else as [`Released`](crate::Displacement::Released). Past the number, the scope that was
  /// released first is forgotten, and is then a scope like any other: an item under it may open a
  /// stream again, and the team keeps that item's key until the scope is released once more. So the
  /// number is as many scopes as may be released while an item of the first of them can still be on
  /// its way. Each scope that is remembered stays allocated.
  ///
  /// They are remembered by scope and not by key: an item that names no scope is not refused once
  /// its key's last stream has ended and each scope that the key has seen is released.
  ///
  /// `0` remembers none. An item of a released scope is then refused as released only where the
  /// scope is the latest of its key, and only until the key's last stream has ended and each scope
  /// that the key has seen is released.
  #[must_use]
  pub fn with_released_scopes(mut self, released_scopes: usize) -> Self {
    self.released_scopes = released_scopes;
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

  /// How long `lane`'s oldest ready stream may wait before the lane is owed service; `None`: it
  /// may starve.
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

/// `fairlane`'s refusal of the queue of `lane`'s depth, under that lane's own index: the queue has
/// one lane, which `fairlane` names 0.
fn depth_refusal<L: Lane>(lane: L, refused: Malformed) -> Malformed {
  match refused {
    Malformed::Capacity(_) => Malformed::Capacity(lane.index()),
    other => other,
  }
}

/// A keyed team's options, resolved against a machine: a machine's fact. Its constructor takes
/// it, and no other kind's.
#[derive(Debug, Clone)]
pub struct Resolved<L: TeamLane> {
  options: Options<L>,
  width: NonZeroUsize,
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

  /// How many items one stream may hold that was opened in `lane`.
  pub(crate) fn depth(&self, lane: L) -> NonZeroUsize {
    self.options.depth(lane)
  }

  /// How many streams may hold a queue at once, where a most is set.
  pub(crate) const fn max_streams(&self) -> Option<NonZeroUsize> {
    self.options.max_streams
  }

  /// How many released scopes the team remembers.
  pub(crate) const fn released_scopes(&self) -> usize {
    self.options.released_scopes
  }

  /// `lane`'s pass limit.
  pub(crate) fn pass_limit(&self, lane: L) -> Option<NonZeroU32> {
    self.options.pass_limit(lane)
  }

  /// `lane`'s longest wait.
  pub(crate) fn max_wait(&self, lane: L) -> Option<Duration> {
    self.options.max_wait(lane)
  }
}

/// Launches a keyed team of resident OS threads whose items of one key's stream are worked one at a
/// time, in order, on one stream state.
///
/// A thread cannot be ended from outside. One that is taken out of service for its silence is left to
/// itself, and may still run, with the state of the stream it had, while another member starts the
/// key's next stream. What that call holds outside its team, such as a file or a session under the
/// key's name, is not free until it returns.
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
/// [`Unstaffed`], carrying [`LaunchFailure::Queue`] if any lane's stream queue could not be made
/// for the real item type, or [`LaunchFailure::Member`] naming the lowest member whose first state
/// did not stand.
pub async fn threads<R, B, G, D, Obs, L, K, C, M, U>(
  runtime: R,
  options: Resolved<L>,
  partitioner: Partitioner<K, C, M, U>,
  parts: Parts<B, D, Obs>,
) -> Result<Staffed<Producer<K, C, <B::State as Work>::Item, G, L, U>>, Unstaffed<B::Error>>
where
  R: RuntimeLite,
  B: Build,
  B::State: Work,
  G: Claim<Answer = <B::State as Work>::Answer, Fault = <B::State as Work>::Fault>,
  D: Downstream<G::Origin, <B::State as Work>::Output>,
  Obs: Observer,
  L: TeamLane,
  K: Eq + Hash + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  M: Mobility<<B::State as Work>::Stream>,
  U: Placer<K> + Send + Sync + 'static,
  <B::State as Work>::Item: Send + 'static,
  <B::State as Work>::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
{
  launch::<
    R,
    ThreadMode<B, Works<B::State>>,
    <B::State as Work>::Item,
    G,
    D,
    Obs,
    L,
    K,
    C,
    <B::State as Work>::Stream,
    M,
    U,
    Straight,
    intake::KeyedIntake<
      K,
      C,
      <B::State as Work>::Item,
      G,
      <B::State as Work>::Stream,
      M,
      <L as Lane>::N,
    >,
  >(runtime, &options, partitioner, parts, ())
  .await
}

/// Launches a keyed team of runtime tasks whose items of one key's stream are worked one at a
/// time, in order, on one stream state.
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
/// The stream's state must be `Send` even under [`Pinned`], because a task's future holds its
/// shelf across polls.
///
/// Dropping the future while the launch is in flight raises an aborting stop with no grace, which
/// the team reads at its next sample. Until that sample a first build goes on; at that sample its
/// task is aborted. What the future still holds of the caller's is let go under a catch: `parts`,
/// where it was never polled; a refusal that nobody took, with its build's error; and the waker it
/// was last polled with. A panic there has nobody to tell, and is disposed of.
///
/// # Errors
///
/// [`Unstaffed`], carrying [`LaunchFailure::Queue`] if any lane's stream queue could not be made
/// for the real item type, or [`LaunchFailure::Member`] naming the lowest member whose first state
/// did not stand.
pub async fn tasks<R, B, G, D, Obs, L, K, C, M, U>(
  runtime: R,
  options: Resolved<L>,
  partitioner: Partitioner<K, C, M, U>,
  parts: Parts<B, D, Obs>,
) -> Result<Staffed<Producer<K, C, <B::State as AsyncWork>::Item, G, L, U>>, Unstaffed<B::Error>>
where
  R: RuntimeLite,
  B: AsyncBuild,
  B::State: AsyncWork,
  G: Claim<Answer = <B::State as AsyncWork>::Answer, Fault = <B::State as AsyncWork>::Fault>,
  D: Downstream<G::Origin, <B::State as AsyncWork>::Output>,
  Obs: Observer,
  L: TeamLane,
  K: Eq + Hash + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  M: Mobility<<B::State as AsyncWork>::Stream>,
  U: Placer<K> + Send + Sync + 'static,
  <B::State as AsyncWork>::Item: Send + Sync + 'static,
  <B::State as AsyncWork>::Fault: fmt::Display + Send + Sync,
  <B::State as AsyncWork>::Stream: Send,
  B::Error: fmt::Display + Send + 'static,
{
  launch::<
    R,
    TaskMode<B, Works<B::State>>,
    <B::State as AsyncWork>::Item,
    G,
    D,
    Obs,
    L,
    K,
    C,
    <B::State as AsyncWork>::Stream,
    M,
    U,
    Straight,
    intake::KeyedIntake<
      K,
      C,
      <B::State as AsyncWork>::Item,
      G,
      <B::State as AsyncWork>::Stream,
      M,
      <L as Lane>::N,
    >,
  >(runtime, &options, partitioner, parts, ())
  .await
}

/// A keyed team's ways, over the lane count of `L`, what stands between each stream's queue and its
/// turns, and its members' intake.
type TeamKeyed<K, C, I, G, S, M, L, B, J> = ways::Keyed<K, C, I, G, S, M, <L as Lane>::N, B, J>;

pub(crate) async fn launch<R, Mode, I, G, D, Obs, L, K, C, S, M, U, B, J>(
  runtime: R,
  options: &Resolved<L>,
  partitioner: Partitioner<K, C, M, U>,
  parts: Parts<Mode::Build, D, Obs>,
  plan: B::Plan,
) -> Result<Staffed<Producer<K, C, I, G, L, U>>, Unstaffed<Mode::Error>>
where
  R: RuntimeLite,
  Mode: DriverMode<TeamKeyed<K, C, I, G, S, M, L, B, J>> + 'static,
  I: Send + 'static,
  G: Claim,
  D: Downstream<G::Origin, Mode::Output>,
  Obs: Observer,
  L: TeamLane,
  K: Eq + Hash + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  S: Default + 'static,
  M: Mobility<S>,
  U: Placer<K> + Send + Sync + 'static,
  B: Lifts<I, G> + 'static,
  J: Intake<Item = I, Claim = G, Seed = intake::KeyedSeed<K, C, I, G, S, M, L::N, B>>,
{
  crate::launch::launch::<
    R,
    Mode,
    TeamKeyed<K, C, I, G, S, M, L, B, J>,
    D,
    Obs,
    Producer<K, C, I, G, L, U>,
  >(
    runtime,
    options.team(),
    options.width(),
    parts,
    |shared: LaunchParts<G>, observer_slot: &mut Held<Obs>| {
      let depths: Array<NonZeroUsize, L::N> = Array::from_fn(|index| {
        let lane = L::from_index(index).expect("resolved lane vocabulary covers every index");
        options.depth(lane)
      });
      // Probe every lane's queue once for the real item type so a ring that cannot be laid out or
      // allocated refuses the launch before any member starts.
      for &depth in &depths {
        let Some(queue) = Queue::<I, G>::new(depth) else {
          return Err(LaunchFailure::Queue);
        };
        drop(queue);
      }
      let express: Array<bool, L::N> = Array::from_fn(|index| {
        let lane = L::from_index(index).expect("resolved lane vocabulary covers every index");
        lane.is_express()
      });
      let policy = TeamPolicy::new(
        shared.clock,
        |row: Row<L::N>| L::from_index(row.index()).and_then(|lane| options.pass_limit(lane)),
        |row: Row<L::N>| L::from_index(row.index()).and_then(|lane| options.max_wait(lane)),
      );
      let mobility = if M::PINS {
        MobilityKind::Pinned
      } else {
        MobilityKind::Movable
      };
      let table = StreamTable::<K, C, I, G, intake::RestedAs<G, S, M>, L::N, B>::new(
        Shape {
          mobility,
          width: options.width(),
          max_streams: options.max_streams(),
          released_scopes: options.released_scopes(),
          depth: depths,
          policy: policy.clone(),
          express,
          plan,
        },
        shared.late,
        shared.lends,
        shared.flusher,
      );
      let observer = observed(
        observer_slot.take().expect(PART_TAKEN),
        options.team().label(),
      );
      let checks = std::sync::Arc::new(producer::Checks::new(
        Arc::clone(&shared.record),
        shared.quarantine,
        Mode::fingerprint,
        std::sync::Arc::clone(&observer),
      ));
      let snapshot: std::sync::Arc<dyn ChannelSnapshot> =
        std::sync::Arc::new(producer::KeyedChannelView::<
          K,
          C,
          I,
          G,
          intake::RestedAs<G, S, M>,
          L,
          B,
        >::new(std::sync::Arc::clone(&table)));
      let way = ways::Keyed::<K, C, I, G, S, M, L::N, B, J>::new(
        std::sync::Arc::clone(&table),
        shared.record,
      );
      let producer = Producer::new(
        checks,
        table,
        partitioner.into_placer(),
        policy,
        shared.token,
      );
      Ok(BuiltChannel {
        way,
        producer,
        snapshot,
        observer,
      })
    },
  )
  .await
}

#[cfg(feature = "serde")]
pub(crate) mod serde_impls;
