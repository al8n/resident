//! A keyed team: each stream belongs to one member at a time.

use core::{
  num::{NonZeroU32, NonZeroUsize},
  time::Duration,
};

use fairlane::{Lane, LaneOptions, Malformed, PerLane};

use crate::{Effective, Limit, Machine, ResolveError, TeamLane, TeamOptions};

pub use address::Address;
pub use partitioner::{Members, Mobility, Movable, Partitioner, Pinned, Placer, Pull};
pub use producer::{LiveOptions, Producer};

mod address;
pub(crate) mod intake;
pub(crate) mod partitioner;
pub(crate) mod producer;
pub(crate) mod ways;

/// A keyed team's options: what every team has, how many items one stream may hold in each lane,
/// how many streams may hold a queue at once, and each lane's pass limit and longest wait.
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
/// `pass_limit` and `max_wait` are lane tables, as a pooled team's are. A `null` is refused by
/// name, and so is an unknown field: `window` among them, which is a pipelined team's; but inside
/// `depth` each value is `fairlane`'s to read. Every field is written, with every lane.
///
/// In TOML, `max_streams` stands above the first table header. Written below `[depth]`, it is that
/// table's, and is refused there as an unknown lane.
///
/// Reading builds the options through [`new`](Self::new), and puts each value of a lane table at
/// the position whose lane bears its name, as `fairlane` reads `depth`: it reads no lane's own
/// index. So it panics only where `new` does, for a hand-written vocabulary that breaks `Lane`'s
/// contract, and a vocabulary whose index does not round-trip is read, for
/// [`resolve`](Self::resolve) to refuse.
///
/// ```toml
/// max_streams = 256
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
  pass_limit: PerLane<Option<NonZeroU32>, L>,
  max_wait: PerLane<Option<Duration>, L>,
}

impl<L: TeamLane> Options<L> {
  /// A keyed team's options: `team`, and each lane's `depth`, which is required.
  ///
  /// No most streams is written. Each lane's pass limit and longest wait are `fairlane`'s own
  /// defaults.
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

  /// How many items one stream may hold in `lane`.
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
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn team(&self) -> &TeamOptions {
    &self.options.team
  }

  /// How many members the team has, on this machine.
  pub(crate) const fn width(&self) -> NonZeroUsize {
    self.width
  }

  /// How many items one stream may hold in `lane`.
  #[allow(dead_code, reason = "used from step 3")]
  pub(crate) fn depth(&self, lane: L) -> NonZeroUsize {
    self.options.depth(lane)
  }

  /// How many streams may hold a queue at once, where a most is set.
  #[allow(dead_code, reason = "used from step 3")]
  pub(crate) const fn max_streams(&self) -> Option<NonZeroUsize> {
    self.options.max_streams
  }

  /// `lane`'s pass limit.
  #[allow(dead_code, reason = "used from step 3")]
  pub(crate) fn pass_limit(&self, lane: L) -> Option<NonZeroU32> {
    self.options.pass_limit(lane)
  }

  /// `lane`'s longest wait.
  #[allow(dead_code, reason = "used from step 3")]
  pub(crate) fn max_wait(&self, lane: L) -> Option<Duration> {
    self.options.max_wait(lane)
  }
}

#[cfg(feature = "serde")]
pub(crate) mod serde_impls;
