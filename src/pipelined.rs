//! A pipelined team: a keyed team whose heavy stage runs on any free member, and whose other stage
//! runs on the stream's owner, in the stream's order.

use core::{
  fmt,
  hash::Hash,
  num::{NonZeroU32, NonZeroUsize},
  time::Duration,
};

use agnostic_lite::RuntimeLite;
use fairlane::{Lane, PerLane};

use crate::{
  AsyncBuild, AsyncPipelined, Build, Claim, Downstream, Effective, Limit, Machine, Observer, Parts,
  Pipelined, ResolveError, Staffed, TeamLane, TeamOptions, Unstaffed,
  body::Stages,
  driver::{TaskMode, ThreadMode},
  entry::Ahead,
  keyed::{self, Mobility, Partitioner, Placer},
};

pub use turn::{AsyncTurn, Turn};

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
/// `resolve`. It is written where it is set. In TOML, `max_streams`, `released_scopes` and `window`
/// stand above the first table header. Reading builds the options as a keyed team's reading builds
/// them, so it panics where [`new`](Self::new) does.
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
  ///
  /// The window bounds how many prepared values a stream holds at once, and how many earlier
  /// prepared items are given up with one that is refused or lost before its `prepare`.
  #[must_use]
  pub fn with_window(mut self, window: Option<NonZeroUsize>) -> Self {
    self.window = window;
    self
  }

  /// What the team has as every team does.
  pub const fn team(&self) -> &TeamOptions {
    self.keyed.team()
  }

  /// How many items one stream may hold that was opened in `lane`, as a keyed team's
  /// [`depth`](keyed::Options::depth) says.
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

  /// How many released scopes the team remembers.
  /// [`DEFAULT_RELEASED_SCOPES`](crate::DEFAULT_RELEASED_SCOPES) by default.
  pub const fn released_scopes(&self) -> usize {
    self.keyed.released_scopes()
  }

  /// The same options, with the newest `released_scopes` released scopes remembered: see
  /// [`keyed::Options::with_released_scopes`].
  #[must_use]
  pub fn with_released_scopes(mut self, released_scopes: usize) -> Self {
    self.keyed = self.keyed.with_released_scopes(released_scopes);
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
  pub(crate) const fn keyed(&self) -> &keyed::Resolved<L> {
    &self.keyed
  }

  /// How many items of one stream may be taken to be prepared and not yet advanced.
  pub(crate) const fn window(&self) -> NonZeroUsize {
    self.window
  }
}

/// Launches a pipelined team of resident OS threads: a keyed team whose body works each item in two
/// stages.
///
/// Any free member [prepares](Pipelined::prepare) a stream's next item, and the stream's owner
/// [advances](Pipelined::advance) what is prepared, in the stream's order. A free member advances
/// before it prepares. A stream has at most [`window`](Options::with_window) items that were taken
/// to be prepared and are not advanced yet. So a slow `advance` fills its window, then its queue,
/// and then its producer waits. A stream that waits for its key's earlier one is not prepared
/// ahead.
///
/// The way in is a keyed team's [`Producer`](keyed::Producer), and a stream opens, ends and is
/// given up as a keyed team's does. Each stage of an item is a turn of its own in a member's
/// [`turns`](crate::MemberSnapshot::turns), and the node below hears `begun`, `requeued` and
/// `begun` again.
///
/// An item and a fault go from the member that prepares to the one that advances, so both are
/// `Send`. The state of a pinned stream stays on its owner's thread, and need not be.
///
/// [`keyed::threads`] says when this future resolves, what dropping it lets go of, and what becomes
/// of a thread that is taken out of service.
///
/// # Errors
///
/// As [`keyed::threads`]'.
pub async fn threads<R, B, G, D, Obs, L, K, C, M, U>(
  runtime: R,
  options: Resolved<L>,
  partitioner: Partitioner<K, C, M, U>,
  parts: Parts<B, D, Obs>,
) -> Result<
  Staffed<keyed::Producer<K, C, <B::State as Pipelined>::Item, G, L, U>>,
  Unstaffed<B::Error>,
>
where
  R: RuntimeLite,
  B: Build,
  B::State: Pipelined,
  G: Claim<Answer = <B::State as Pipelined>::Answer, Fault = <B::State as Pipelined>::Fault>,
  D: Downstream<G::Origin, <B::State as Pipelined>::Output>,
  Obs: Observer,
  L: TeamLane,
  K: Eq + Hash + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  M: Mobility<<B::State as Pipelined>::Stream>,
  U: Placer<K> + Send + Sync + 'static,
  <B::State as Pipelined>::Item: Send + 'static,
  <B::State as Pipelined>::Fault: fmt::Display + Send,
  B::Error: fmt::Display + Send + 'static,
{
  keyed::launch::<
    R,
    ThreadMode<B, Stages<B::State>>,
    <B::State as Pipelined>::Item,
    G,
    D,
    Obs,
    L,
    K,
    C,
    <B::State as Pipelined>::Stream,
    M,
    U,
    Ahead<<B::State as Pipelined>::Item, G, <B::State as Pipelined>::Prepared>,
    intake::PipelinedIntake<
      K,
      C,
      <B::State as Pipelined>::Item,
      G,
      <B::State as Pipelined>::Stream,
      M,
      <L as Lane>::N,
      <B::State as Pipelined>::Prepared,
    >,
  >(
    runtime,
    options.keyed(),
    partitioner,
    parts,
    options.window(),
  )
  .await
}

/// Launches a pipelined team of runtime tasks: the team of [`threads`], whose two stages are
/// awaited.
///
/// Every member may wait inside a [`prepare`](AsyncPipelined::prepare) at once. So one stream has
/// up to its [`window`](Options::with_window) of answers under way, and its
/// [`advance`](AsyncPipelined::advance) still takes them in the stream's order. What a member
/// waits for there is its own silence: [`AsyncPipelined::prepare`] says what a body does about
/// that.
///
/// [`keyed::tasks`] says what a body that computes without awaiting holds up, what a runtime's
/// `abort` may run on the team's supervisor's task, when this future resolves, and what dropping
/// it lets go of.
///
/// # Errors
///
/// As [`keyed::tasks`]'.
pub async fn tasks<R, B, G, D, Obs, L, K, C, M, U>(
  runtime: R,
  options: Resolved<L>,
  partitioner: Partitioner<K, C, M, U>,
  parts: Parts<B, D, Obs>,
) -> Result<
  Staffed<keyed::Producer<K, C, <B::State as AsyncPipelined>::Item, G, L, U>>,
  Unstaffed<B::Error>,
>
where
  R: RuntimeLite,
  B: AsyncBuild,
  B::State: AsyncPipelined,
  G: Claim<
      Answer = <B::State as AsyncPipelined>::Answer,
      Fault = <B::State as AsyncPipelined>::Fault,
    >,
  D: Downstream<G::Origin, <B::State as AsyncPipelined>::Output>,
  Obs: Observer,
  L: TeamLane,
  K: Eq + Hash + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  M: Mobility<<B::State as AsyncPipelined>::Stream>,
  U: Placer<K> + Send + Sync + 'static,
  <B::State as AsyncPipelined>::Item: Send + Sync + 'static,
  <B::State as AsyncPipelined>::Fault: fmt::Display + Send + Sync,
  <B::State as AsyncPipelined>::Stream: Send,
  B::Error: fmt::Display + Send + 'static,
{
  keyed::launch::<
    R,
    TaskMode<B, Stages<B::State>>,
    <B::State as AsyncPipelined>::Item,
    G,
    D,
    Obs,
    L,
    K,
    C,
    <B::State as AsyncPipelined>::Stream,
    M,
    U,
    Ahead<<B::State as AsyncPipelined>::Item, G, <B::State as AsyncPipelined>::Prepared>,
    intake::PipelinedIntake<
      K,
      C,
      <B::State as AsyncPipelined>::Item,
      G,
      <B::State as AsyncPipelined>::Stream,
      M,
      <L as Lane>::N,
      <B::State as AsyncPipelined>::Prepared,
    >,
  >(
    runtime,
    options.keyed(),
    partitioner,
    parts,
    options.window(),
  )
  .await
}

#[cfg(feature = "serde")]
mod serde_impls;

#[cfg(all(test, not(loom)))]
mod tests;
