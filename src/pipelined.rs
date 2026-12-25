//! A pipelined team: a keyed team whose heavy stage runs on any free member, and whose other stage
//! runs on the stream's owner, in the stream's order.

use core::{
  num::{NonZeroU32, NonZeroUsize},
  time::Duration,
};

use fairlane::PerLane;

use crate::{Effective, Limit, Machine, ResolveError, TeamLane, TeamOptions, keyed};

pub use turn::Turn;

pub(crate) mod body;
pub(crate) mod intake;
mod turn;
pub(crate) mod window;

/// A pipelined team's options: a keyed team's, and the window.
///
/// A door that takes a lane panics as a keyed team's does, with a vocabulary that breaks `Lane`'s
/// contract, and so do [`new`](Self::new) and [`resolve`](Self::resolve): see [`keyed::Options`].
/// A lane whose index is not below the count, and that no index answers, is invisible to `resolve`,
/// which succeeds, and a door that takes that lane panics.
///
/// # Its document
///
/// Behind the `serde` feature a pipelined team's document is a keyed team's, flat, with `window`
/// beside its fields: a number above zero, which may be left out, and is then the width, read at
/// `resolve`. It is written where it is set. In TOML, `max_streams` and `window` stand above the
/// first table header. Reading builds the options as a keyed team's reading builds them, so it
/// panics where [`new`](Self::new) does.
///
/// ```toml
/// max_streams = 256
/// window = 4
///
/// [team]
/// width = { fixed = 4 }
/// stall_timeout = "30s"
/// build_timeout = "3m"
///
/// [depth]
/// interactive = 8
/// batch = 64
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options<L: TeamLane> {
  keyed: keyed::Options<L>,
  window: Option<NonZeroUsize>,
}

impl<L: TeamLane> Options<L> {
  /// A pipelined team's options: `team`, and each lane's `depth`, which is required.
  ///
  /// No window is written, so it is the width, read at `resolve`. No most streams is written. Each
  /// lane's pass limit and longest wait are `fairlane`'s own defaults.
  ///
  /// # Panics
  ///
  /// As [`keyed::Options::new`].
  pub fn new(team: TeamOptions, depth: PerLane<NonZeroUsize, L>) -> Self {
    Self {
      keyed: keyed::Options::new(team, depth),
      window: None,
    }
  }

  /// These options, resolved against `machine`, as a keyed team's are; the window, where none was
  /// written, is the width.
  ///
  /// # Errors
  ///
  /// As [`keyed::Options::resolve`].
  ///
  /// # Panics
  ///
  /// As [`keyed::Options::resolve`].
  pub fn resolve(&self, machine: &Machine) -> Result<Resolved<L>, ResolveError> {
    let keyed = self.keyed.resolve(machine)?;
    let width = keyed.width();
    Ok(Resolved {
      window: self.window.unwrap_or(width),
      keyed,
    })
  }

  /// How many items of one stream may be taken to be prepared and not yet advanced; `None`: the
  /// width, read at `resolve`.
  pub const fn window(&self) -> Option<NonZeroUsize> {
    self.window
  }

  /// The same options, with `window`; `None` is the width, read at `resolve`.
  #[must_use]
  pub fn with_window(mut self, window: Option<NonZeroUsize>) -> Self {
    self.window = window;
    self
  }

  /// What the team has as every team does.
  pub const fn team(&self) -> &TeamOptions {
    self.keyed.team()
  }

  /// How many items one stream may hold in `lane`.
  pub fn depth(&self, lane: L) -> NonZeroUsize {
    self.keyed.depth(lane)
  }

  /// How many streams may hold a queue at once; `None`, the default, sets no most.
  pub const fn max_streams(&self) -> Option<NonZeroUsize> {
    self.keyed.max_streams()
  }

  /// The same options, with `max_streams` streams at most; `None` sets no most.
  #[must_use]
  pub fn with_max_streams(mut self, max_streams: Option<NonZeroUsize>) -> Self {
    self.keyed = self.keyed.with_max_streams(max_streams);
    self
  }

  /// How many times `lane` may be passed over before it is owed service; `None`: it may starve.
  pub fn pass_limit(&self, lane: L) -> Option<NonZeroU32> {
    self.keyed.pass_limit(lane)
  }

  /// The same options, with `pass_limit` for `lane`. `None` takes that rule off the lane, as
  /// `fairlane`'s `PassLimit::with_lane` does.
  #[must_use]
  pub fn with_pass_limit(mut self, lane: L, pass_limit: Option<NonZeroU32>) -> Self {
    self.keyed = self.keyed.with_pass_limit(lane, pass_limit);
    self
  }

  /// How long `lane`'s oldest ready stream may wait before the lane is owed service; `None`: it
  /// may starve.
  pub fn max_wait(&self, lane: L) -> Option<Duration> {
    self.keyed.max_wait(lane)
  }

  /// The same options, with `max_wait` for `lane`. `None` takes that rule off the lane, as
  /// `fairlane`'s `Elapsed::with_lane` does.
  #[must_use]
  pub fn with_max_wait(mut self, lane: L, max_wait: Option<Duration>) -> Self {
    self.keyed = self.keyed.with_max_wait(lane, max_wait);
    self
  }
}

/// A pipelined team's options, resolved against a machine: a machine's fact. Its constructor takes
/// it, and no other kind's.
#[derive(Debug, Clone)]
pub struct Resolved<L: TeamLane> {
  keyed: keyed::Resolved<L>,
  window: NonZeroUsize,
}

impl<L: TeamLane> Resolved<L> {
  /// The stall timeout in force, with the tier it came from: the same as its options answer.
  pub fn stall_timeout(&self) -> Effective<Limit> {
    self.keyed.stall_timeout()
  }

  /// The build timeout in force, with the tier it came from: the same as its options answer.
  pub fn build_timeout(&self) -> Effective<Limit> {
    self.keyed.build_timeout()
  }

  /// What a keyed team of these options reads.
  #[allow(dead_code, reason = "used from step 4")]
  pub(crate) const fn keyed(&self) -> &keyed::Resolved<L> {
    &self.keyed
  }

  /// How many items of one stream may be taken to be prepared and not yet advanced.
  #[allow(dead_code, reason = "used from step 4")]
  pub(crate) const fn window(&self) -> NonZeroUsize {
    self.window
  }
}

#[cfg(feature = "serde")]
mod serde_impls;
