//! What a law hands the `Sim`: its team, and the scripts of its parties, each keyed by coordinate,
//! so that one plan is one run.

use core::{
  num::{NonZeroU32, NonZeroUsize},
  time::Duration,
};
use std::collections::{BTreeMap, BTreeSet};

use super::Out;
use crate::{
  Fingerprint, Limit, Machine, Member, MemberIndex, Priority, TeamOptions, Width,
  fixtures::{Item, LABEL},
  pooled::{self, Resolved},
  supervisor::MemberKind,
};

/// A gate that a script waits on, until its law opens it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Gate(pub(super) u32);

/// One act of a body's script, for one item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Act {
  /// One output, polled to its end.
  Emit,
  /// One poll of a door that stays open: a task's.
  PollEmit,
  /// It lets go of the door that it left open: a task's.
  LetGo,
  /// A future of the body's own, which resolves once its gate is opened: a task's.
  Await(Gate),
  /// It reads whether the item's caller let go.
  Withdrawn,
  /// It leaves the item unanswered.
  Forget,
  /// The call panics, with [`PANIC`].
  Panic,
  /// The call returns `Fatal`, with [`LOSE`].
  Lose,
  /// The call returns `Recoverable`, with [`FAIL`].
  Fail,
  /// It does not go on until its gate is opened.
  Stall(Gate),
  /// Loops calling `emit` on this item, one try per step.
  SpinEmit,
  /// Answers this item once, then loops calling `answer` on it, one try per step.
  SpinAnswer,
  /// Arms `below.panic_next_ready()` before the next act.
  PanicNextReady,
  /// Arms `below.panic_next_send()` before the next act.
  PanicNextSend,
  /// Arms `below.panic_next_clone()` before the next act.
  PanicNextClone,
  /// Sends one request to the simulator's declared service, polled to its end.
  Request,
  /// Sends one request to an undeclared service, polled to its end.
  RequestUndeclared,
  /// Loops asking an undeclared service, one try per step.
  SpinRequestUndeclared,
  /// Calls `give_up_stream` on the turn's doors.
  GiveUpStream,
  /// Answers the current item with its id immediately (before remaining acts run).
  AnswerNow,
}

/// What a build does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum BuildAct {
  /// It builds a state.
  #[default]
  Builds,
  /// It answers `Later`.
  Later,
  /// It answers `Never`.
  Never,
  /// It panics inside its catch.
  Panic,
  /// It dies outside its catch.
  Die,
  /// It does not go on until its gate is opened, and then builds.
  Stall(Gate),
  /// The system gives it no thread.
  NoThread,
}

/// What a hook does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum HookAct {
  /// It returns.
  #[default]
  Returns,
  /// It does not return until its gate is opened.
  Stall(Gate),
  /// It sends this through its tail, polled to its end, and then returns.
  Emits(Out),
  /// It panics, with [`PANIC`].
  Panics,
}

/// What a state's drop does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum DropAct {
  /// It returns.
  #[default]
  Returns,
  /// It panics.
  Panic,
  /// It does not return until its gate is opened.
  Stall(Gate),
}

/// What a scripted panic says.
pub(super) const PANIC: &str = "the script panicked";

/// The fault a scripted `Fatal` carries.
pub(super) const LOSE: &str = "the script lost its state";

/// The fault a scripted `Recoverable` carries.
pub(super) const FAIL: &str = "the script failed";

/// What a build that answers `Later` or `Never` says, and what one that panics says.
pub(super) const UNBUILT: &str = "the script gave no state";

/// A law's team and its scripts.
pub(super) struct Plan {
  /// Threads, or tasks.
  pub(super) kind: MemberKind,
  pub(super) width: usize,
  /// Each lane's batch cap; the crate's default where `None`.
  pub(super) batch: Option<usize>,
  /// Each lane's capacity.
  pub(super) capacity: usize,
  /// Each lane's per-stream queue depth (keyed teams).
  pub(super) depth: usize,
  /// Maximum items taken to be prepared and not yet advanced per stream (pipelined teams);
  /// defaults to `width`.
  pub(super) window: Option<usize>,
  /// Maximum concurrent open streams (keyed teams); `None` sets no cap.
  pub(super) max_streams: Option<usize>,
  /// The node below's room.
  pub(super) room: usize,
  /// The window of the order that stands before the node below, where the team has one; and how
  /// many panics in a row close a lane there.
  pub(super) ordered: Option<NonZeroUsize>,
  pub(super) panic_limit: Option<NonZeroU32>,
  /// Capacity per lane of the simulated service beside the team, if declared.
  pub(super) service_capacity: Option<usize>,
  pub(super) stall_timeout: Duration,
  pub(super) stall_notice: Option<Duration>,
  pub(super) sample_period: Duration,
  pub(super) restart_limit: u32,
  pub(super) backoff: Duration,
  pub(super) max_backoff: Duration,
  acts: BTreeMap<u64, Vec<Act>>,
  prepare_acts: BTreeMap<u64, Vec<Act>>,
  prepare_acts_again: BTreeMap<u64, Vec<Act>>,
  fingerprints: BTreeMap<u64, u8>,
  withdrawn: BTreeSet<u64>,
  builds: BTreeMap<(u32, u64), BuildAct>,
  hooks: BTreeMap<u32, HookAct>,
  drops: BTreeMap<(u32, u64), DropAct>,
  addresses: BTreeMap<u64, (u64, Option<u64>, bool)>,
  default_panics: BTreeSet<u64>,
  unopened: BTreeSet<u64>,
  stream_drops: BTreeMap<u64, DropAct>,
}

impl Plan {
  /// The standing plan, for a team of `width` members of `kind`: no stall notice; a sample period
  /// of 1 s; a stall timeout of 60 s; no build timeout; a restart limit of 5; a backoff of 1 s,
  /// and a longest backoff of 60 s; each lane's capacity 8; the node below's room 8; no item with
  /// a fingerprint, and no act.
  pub(super) fn standing(kind: MemberKind, width: usize) -> Self {
    Self {
      kind,
      width,
      batch: None,
      capacity: 8,
      depth: 8,
      window: None,
      max_streams: None,
      room: 8,
      ordered: None,
      panic_limit: None,
      service_capacity: None,
      stall_timeout: Duration::from_secs(60),
      stall_notice: None,
      sample_period: Duration::from_secs(1),
      restart_limit: 5,
      backoff: Duration::from_secs(1),
      max_backoff: Duration::from_secs(60),
      acts: BTreeMap::new(),
      prepare_acts: BTreeMap::new(),
      prepare_acts_again: BTreeMap::new(),
      fingerprints: BTreeMap::new(),
      withdrawn: BTreeSet::new(),
      builds: BTreeMap::new(),
      hooks: BTreeMap::new(),
      drops: BTreeMap::new(),
      addresses: BTreeMap::new(),
      default_panics: BTreeSet::new(),
      unopened: BTreeSet::new(),
      stream_drops: BTreeMap::new(),
    }
  }

  /// The team sends into an order with `window`, before the node below.
  pub(super) fn ordered(mut self, window: usize) -> Self {
    self.ordered = NonZeroUsize::new(window);
    self
  }

  /// Each lane's batch cap is `batch`.
  pub(super) fn batch(mut self, batch: usize) -> Self {
    self.batch = Some(batch);
    self
  }

  /// Each lane holds `capacity` items.
  pub(super) fn capacity(mut self, capacity: usize) -> Self {
    self.capacity = capacity;
    self
  }

  /// Each lane's per-stream queue depth is `depth`.
  pub(super) fn depth(mut self, depth: usize) -> Self {
    self.depth = depth;
    self
  }

  /// Each stream's pipelined window is `window` (defaults to the team's width).
  pub(super) fn window(mut self, window: usize) -> Self {
    self.window = Some(window);
    self
  }

  /// Effective pipelined window size: `window` if set, otherwise `width`.
  pub(super) fn window_size(&self) -> usize {
    self.window.unwrap_or(self.width)
  }

  /// At most `max` streams may hold an open queue at once (`None` removes the cap).
  pub(super) fn max_streams(mut self, max: Option<usize>) -> Self {
    self.max_streams = max;
    self
  }

  /// Sets the keyed address `(key, scope, ends)` for item `id`.
  pub(super) fn address(mut self, id: u64, key: u64, scope: Option<u64>, ends: bool) -> Self {
    self.addresses.insert(id, (key, scope, ends));
    self
  }

  /// Mutably sets the keyed address `(key, scope, ends)` for item `id`.
  pub(super) fn set_address(&mut self, id: u64, key: u64, scope: Option<u64>, ends: bool) {
    self.addresses.insert(id, (key, scope, ends));
  }

  /// A stream state's `Default` panics for `key`.
  pub(super) fn default_panics(mut self, key: u64) -> Self {
    self.default_panics.insert(key);
    self
  }

  /// The table's opener returns `None` when opening a stream for `key`.
  pub(super) fn unopened(mut self, key: u64) -> Self {
    self.unopened.insert(key);
    self
  }

  /// The drop of `key`'s stream state does `act`.
  pub(super) fn stream_drop(mut self, key: u64, act: DropAct) -> Self {
    self.stream_drops.insert(key, act);
    self
  }

  /// Mutably sets what the drop of `key`'s stream state does.
  pub(super) fn set_stream_drop(&mut self, key: u64, act: DropAct) {
    self.stream_drops.insert(key, act);
  }

  /// The keyed address `(key, scope, ends)` of item `id` (defaults to `(id, None, false)`).
  pub(super) fn address_of(&self, id: u64) -> (u64, Option<u64>, bool) {
    self
      .addresses
      .get(&id)
      .copied()
      .unwrap_or((id, None, false))
  }

  /// Whether `key`'s stream state `Default` panics.
  pub(super) fn default_panics_for(&self, key: u64) -> bool {
    self.default_panics.contains(&key)
  }

  /// Keys whose stream opener returns `None`.
  pub(super) fn unopened_keys(&self) -> BTreeSet<u64> {
    self.unopened.clone()
  }

  /// What the drop of `key`'s stream state does.
  pub(super) fn stream_drop_of(&self, key: u64) -> DropAct {
    self.stream_drops.get(&key).copied().unwrap_or_default()
  }

  /// The node below has `room` units of room.
  pub(super) fn room(mut self, room: usize) -> Self {
    self.room = room;
    self
  }

  /// Hands a simulated service with `capacity` units per lane to the team.
  pub(super) fn with_service(mut self, capacity: usize) -> Self {
    self.service_capacity = Some(capacity);
    self
  }

  /// The item `id`'s acts, in order (for `work` or `advance`).
  pub(super) fn acts(mut self, id: u64, acts: &[Act]) -> Self {
    self.acts.insert(id, acts.to_vec());
    self
  }

  /// The item `id`'s first `prepare` acts, in order. Panics if any act needs a door.
  pub(super) fn prepare_acts(mut self, id: u64, acts: &[Act]) -> Self {
    check_prepare_acts(acts);
    self.prepare_acts.insert(id, acts.to_vec());
    self
  }

  /// The item `id`'s second `prepare` acts (when its first `prepare` was lost with `Lose`).
  /// Panics if any act needs a door.
  pub(super) fn prepare_acts_again(mut self, id: u64, acts: &[Act]) -> Self {
    check_prepare_acts(acts);
    self.prepare_acts_again.insert(id, acts.to_vec());
    self
  }

  /// The item `id`'s `prepare` acts for its first (`second == false`) or second (`second == true`)
  /// call.
  pub(super) fn prepare_acts_of(&self, id: u64, second: bool) -> &[Act] {
    if second {
      self
        .prepare_acts_again
        .get(&id)
        .map(Vec::as_slice)
        .unwrap_or_default()
    } else {
      self
        .prepare_acts
        .get(&id)
        .map(Vec::as_slice)
        .unwrap_or_default()
    }
  }

  /// The item `id`'s fingerprint is `byte`, thirty-two times.
  pub(super) fn fingerprint(mut self, id: u64, byte: u8) -> Self {
    self.fingerprints.insert(id, byte);
    self
  }

  /// The item `id`'s caller lets go before it is sent.
  pub(super) fn let_go_before_send(mut self, id: u64) -> Self {
    self.withdrawn.insert(id);
    self
  }

  /// The build of member `index`'s generation `generation` does `act`.
  pub(super) fn build(mut self, index: u32, generation: u64, act: BuildAct) -> Self {
    self.builds.insert((index, generation), act);
    self
  }

  /// Member `index`'s hook does `act`.
  pub(super) fn set_hook(&mut self, index: u32, act: HookAct) {
    self.hooks.insert(index, act);
  }

  /// The drop of the state of member `index`'s generation `generation` does `act`.
  pub(super) fn set_drop(&mut self, index: u32, generation: u64, act: DropAct) {
    self.drops.insert((index, generation), act);
  }

  /// The item `id`'s acts.
  pub(super) fn acts_of(&self, id: u64) -> &[Act] {
    self.acts.get(&id).map(Vec::as_slice).unwrap_or_default()
  }

  /// The item `id`, as its producer sends it.
  pub(super) fn item(&self, id: u64) -> Item {
    match self.fingerprints.get(&id) {
      Some(&byte) => Item::new(id).with_fingerprint(byte),
      None => Item::new(id),
    }
  }

  /// The item `id`'s fingerprint, where it has one.
  pub(super) fn fingerprint_of(&self, id: u64) -> Option<Fingerprint> {
    self
      .fingerprints
      .get(&id)
      .map(|&byte| Fingerprint::new([byte; 32]))
  }

  /// Whether the item `id`'s caller lets go before it is sent.
  pub(super) fn withdrawn(&self, id: u64) -> bool {
    self.withdrawn.contains(&id)
  }

  /// What `member`'s build does.
  pub(super) fn build_of(&self, member: Member) -> BuildAct {
    let key = (member.index().get(), member.generation().get());
    self.builds.get(&key).copied().unwrap_or_default()
  }

  /// What member `index`'s hook does.
  pub(super) fn hook_of(&self, index: MemberIndex) -> HookAct {
    self.hooks.get(&index.get()).copied().unwrap_or_default()
  }

  /// What the drop of `member`'s state does.
  pub(super) fn drop_of(&self, member: Member) -> DropAct {
    let key = (member.index().get(), member.generation().get());
    self.drops.get(&key).copied().unwrap_or_default()
  }

  /// The team, resolved by the crate's own `resolve`.
  pub(super) fn resolved(&self) -> Resolved<Priority> {
    let at_least_one = |n: usize| NonZeroUsize::new(n).expect("a count of at least one");
    let team = TeamOptions::new(
      LABEL,
      Width::Fixed(at_least_one(self.width)),
      Limit::After(self.stall_timeout),
      Limit::Unlimited,
    )
    .with_stall_notice(self.stall_notice)
    .with_sample_period(self.sample_period)
    .with_restart_limit(self.restart_limit)
    .with_backoff(self.backoff)
    .with_max_backoff(self.max_backoff);
    let lane = fairlane::LaneOptions::new(at_least_one(self.capacity));
    let mut options = pooled::Options::new(team, fairlane::Options::from_fn(|_| lane));
    if let Some(batch) = self.batch {
      options = options
        .with_batch(Priority::Interactive, at_least_one(batch))
        .with_batch(Priority::Batch, at_least_one(batch));
    }
    options
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("the plan's team resolves")
  }
}

/// Ensures `prepare` scripts contain only acts that need no turn door.
fn check_prepare_acts(acts: &[Act]) {
  for act in acts {
    assert!(
      matches!(
        act,
        Act::Stall(_) | Act::Await(_) | Act::Panic | Act::Lose | Act::Fail
      ),
      "a `prepare` has no door, so `{act:?}` is not allowed in `prepare_acts`"
    );
  }
}
