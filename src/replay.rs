//! A recorded run of one team's supervisor, played again.
//!
//! Attach a [`Tape`] to a team through [`Parts::with_tape`](crate::Parts::with_tape) and keep a
//! clone of it. Before the supervisor decides on each input, the driver appends that input and its
//! monotonic timestamp (counted from the launch; no wall-clock time is recorded) to the tape.
//! Calling [`Tape::replay`] feeds the recorded launch and inputs back through this build's
//! supervisor and returns every supervisor [`Event`] along with a human-readable action trace.
//!
//! # What a tape holds, and what it leaves out
//!
//! - **Supervisor inputs alone.** A tape does not hold items' outcomes or streams.
//! - **Supervisor events alone.** [`Replay::events`] contains the events that the supervisor
//!   answered, in order: every [`Event::Watched`], [`Event::Built`], [`Event::Lost`],
//!   [`Event::Retired`], [`Event::Slow`], [`Event::OutOfService`], [`Event::Died`], and
//!   [`Event::Detached`], together with the two [`Event::Defect`]s that the supervisor answers
//!   itself (when the flusher ended with no stated end, or when every flusher generation is spent).
//!   It holds no event that another party tells the observer: no [`Event::CallbackPanicked`],
//!   whoever caught it; no [`Event::Stopped`]; and no [`Event::Defect`] that the driver or a
//!   member tells.
//! - **Caller text.** A tape carries text supplied by caller code: the team's label, what a loss
//!   said (a panic's message or a body's fault), and a build's error as text.
//! - **Durations.** Durations in the launch and inputs are written in nanoseconds as `u64`; any
//!   duration beyond `u64::MAX` nanoseconds (about 584 years) is written as `u64::MAX`.
//! - **This build's supervisor.** A replay answers what this build's supervisor does with the
//!   tape. Read a tape with the version of the crate that wrote it.
//! - **Unbounded growth.** A tape grows for as long as the team lives: one entry for each fact,
//!   and one for each sample period, which holds a line for each member. Use it for runs that are
//!   being investigated, not for teams that run indefinitely.

use core::{
  fmt::{self, Write as _},
  mem,
  num::{NonZeroU32, NonZeroUsize},
  time::Duration,
};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use fairlane::Moment;
use serde::{
  Deserialize, Deserializer, Serialize, Serializer,
  de::{self, MapAccess, SeqAccess, Visitor},
  ser::SerializeStruct,
};
use smol_bytes::Utf8Bytes;

use crate::{
  Activity, Event, Generation, Limit, LossKind, Member, MemberIndex, Stopping, Tier, Tiered,
  Unbuilt,
  driver::Fact,
  heartbeat::{Reading, Run, Sample},
  ledger::{Stage, TurnKind},
  supervisor::{Action, Change, Input, MemberKind, Numbers, Supervisor, Timer},
};

/// Acquires `mutex`, recovering the inner value if another thread panicked while holding it.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A duration in nanoseconds, clamped to `u64::MAX` (about 584 years).
fn nanos(duration: Duration) -> u64 {
  u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// The document format version of a [`Tape`]. Changing any private type of this file moves it.
const VERSION: u32 = 1;

/// Top-level fields of a serialized [`Tape`], in the order they are written.
const TAPE_FIELDS: &[&str] = &["version", "launch", "inputs"];

/// What a team's supervisor was told, in order. A clone is the same tape.
///
/// Hand a clone to a team through [`Parts::with_tape`](crate::Parts::with_tape) and keep the other
/// handle so the tape outlives a team that stops or dies. A tape belongs to one team alone:
/// handing the same tape to a second team, or handing a tape read through
/// [`Deserialize`](serde::Deserialize) to a team, panics in
/// [`Parts::with_tape`](crate::Parts::with_tape).
///
/// # Serialization
///
/// [`Serialize`](serde::Serialize) clones the tape's contents under its lock and writes them once
/// the lock is released, so no serializer code runs under the lock. Write a tape out after its
/// team finishes, since that clone keeps the supervisor waiting while it runs.
///
/// A tape is written as a map of three keys in order: `version`, `launch`, and `inputs`.
/// [`Deserialize`](serde::Deserialize) reads from a map whose first key is `version`, or from a
/// sequence whose first element is the version, refusing another version before reading any other
/// key and refusing a map whose first key is not `version`. A launch whose width is `0`, or whose
/// default timeout tier is absent, is refused as it is read.
#[derive(Clone)]
pub struct Tape {
  reel: Arc<Mutex<Reel>>,
}

struct Reel {
  handed: bool,
  launch: Option<Launch>,
  inputs: Vec<(u64, Taped)>,
}

impl Tape {
  /// Creates an empty tape, ready to be handed to one team through
  /// [`Parts::with_tape`](crate::Parts::with_tape).
  pub fn new() -> Self {
    Self {
      reel: Arc::new(Mutex::new(Reel {
        handed: false,
        launch: None,
        inputs: Vec::new(),
      })),
    }
  }

  /// Replays the recorded launch and inputs through this build's supervisor, returning every
  /// supervisor [`Event`] and a text trace of the launch, inputs, and resulting actions.
  ///
  /// An untouched tape with no recorded launch answers an empty [`Replay`].
  ///
  /// This is intended for a tape written by this crate. A document from another source is checked
  /// by its shape alone; replaying an arbitrary document may panic or allocate the memory that its
  /// recorded width asks for.
  pub fn replay(&self) -> Replay {
    let (launch, inputs) = {
      let reel = lock(&self.reel);
      (reel.launch.clone(), reel.inputs.clone())
    };
    let Some(launch) = launch else {
      return Replay {
        events: Vec::new(),
        text: String::new(),
      };
    };
    let mut events = Vec::new();
    let mut text = String::new();
    let _ = writeln!(text, "0.000000000 launch {launch:?}");
    let (label, numbers, width, kind) = launch.into_parts();
    let (mut supervisor, initial) =
      Supervisor::over(label, numbers, width, kind, Moment::from_nanos(0));
    record_actions(&initial, &mut events, &mut text);
    for (at_nanos, taped) in inputs {
      let now = Moment::from_nanos(at_nanos);
      let input = Input::from(taped);
      let secs = at_nanos / 1_000_000_000;
      let rem = at_nanos % 1_000_000_000;
      let _ = writeln!(text, "{secs}.{rem:09} {input:?}");
      let actions = supervisor.handle(now, input);
      record_actions(&actions, &mut events, &mut text);
    }
    Replay { events, text }
  }

  /// Marks this tape as belonging to one team. Panics once the lock is released if it was already
  /// handed over or read from a document.
  pub(crate) fn hand_over(&self) {
    let already = {
      let mut reel = lock(&self.reel);
      mem::replace(&mut reel.handed, true)
    };
    assert!(
      !already,
      "a tape belongs to one team alone, and a tape read from a document cannot record again"
    );
  }

  /// Records the team's launch parameters before its first input.
  pub(crate) fn launched(&self, launch: Launch) {
    lock(&self.reel).launch = Some(launch);
  }

  /// Records one supervisor input and the moment it arrived.
  pub(crate) fn heard(&self, now: Moment, input: &Input) {
    let taped = Taped::from(input);
    lock(&self.reel).inputs.push((now.as_nanos(), taped));
  }

  /// Constructs a read-only tape from a deserialized document.
  fn from_parts(launch: Option<Launch>, inputs: Vec<(u64, Taped)>) -> Self {
    Self {
      reel: Arc::new(Mutex::new(Reel {
        handed: true,
        launch,
        inputs,
      })),
    }
  }
}

impl Default for Tape {
  fn default() -> Self {
    Self::new()
  }
}

impl fmt::Debug for Tape {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let inputs = lock(&self.reel).inputs.len();
    f.debug_struct("Tape").field("inputs", &inputs).finish()
  }
}

impl Serialize for Tape {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    let (launch, inputs) = {
      let reel = lock(&self.reel);
      (reel.launch.clone(), reel.inputs.clone())
    };
    let mut state = serializer.serialize_struct("Tape", TAPE_FIELDS.len())?;
    state.serialize_field("version", &VERSION)?;
    state.serialize_field("launch", &launch)?;
    state.serialize_field("inputs", &inputs)?;
    state.end()
  }
}

impl<'de> Deserialize<'de> for Tape {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_struct("Tape", TAPE_FIELDS, TapeVisitor)
  }
}

/// The result of [`Tape::replay`]: the supervisor's events in order, and a text trace formatted
/// through [`Display`](fmt::Display).
///
/// The text has one line for the launch and one for each input (its moment in seconds with nine
/// decimal places and its `Debug`), followed by each resulting action indented by two spaces. It
/// is meant for a person, and its format may change in any release.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replay {
  events: Vec<Event>,
  text: String,
}

impl Replay {
  /// Every event the supervisor answered while replaying the tape, in order.
  pub fn events(&self) -> &[Event] {
    &self.events
  }
}

impl fmt::Display for Replay {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.text)
  }
}

/// Appends each action's debug line and records every [`Action::Tell`] event.
fn record_actions(actions: &[Action], events: &mut Vec<Event>, text: &mut String) {
  for action in actions {
    let _ = writeln!(text, "  {action:?}");
    if let Action::Tell(event) = action {
      events.push(event.clone());
    }
  }
}

/// Verifies that a tape document's version matches [`VERSION`].
fn check_version<E: de::Error>(version: u64) -> Result<(), E> {
  if version == u64::from(VERSION) {
    Ok(())
  } else {
    Err(E::custom(format_args!(
      "this tape has version {version}, and this build of `resident` reads version {VERSION}"
    )))
  }
}

/// Verifies invariants of a deserialized launch before accepting it.
fn check_launch<E: de::Error>(launch: Option<&Launch>) -> Result<(), E> {
  if let Some(launch) = launch {
    if launch.stall_timeout[0].is_none() {
      return Err(E::custom(
        "a tape's launch `stall_timeout` must include the default tier",
      ));
    }
    if launch.build_timeout[0].is_none() {
      return Err(E::custom(
        "a tape's launch `build_timeout` must include the default tier",
      ));
    }
  }
  Ok(())
}

struct TapeVisitor;

impl<'de> Visitor<'de> for TapeVisitor {
  type Value = Tape;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a tape document beginning with `version`, followed by `launch` and `inputs`")
  }

  fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Tape, A::Error> {
    match map.next_key::<FirstKey>()? {
      Some(FirstKey::Version) => {}
      Some(FirstKey::Other) => {
        return Err(de::Error::custom(
          "a tape's document begins with its version",
        ));
      }
      None => return Err(de::Error::missing_field("version")),
    }
    let version: u64 = map.next_value()?;
    check_version(version)?;
    let mut launch: Option<Option<Launch>> = None;
    let mut inputs: Option<Vec<(u64, Taped)>> = None;
    while let Some(field) = map.next_key::<TapeField>()? {
      match field {
        TapeField::Version => return Err(de::Error::duplicate_field("version")),
        TapeField::Launch => {
          if launch.is_some() {
            return Err(de::Error::duplicate_field("launch"));
          }
          let value: Option<Launch> = map.next_value()?;
          check_launch(value.as_ref())?;
          launch = Some(value);
        }
        TapeField::Inputs => {
          if inputs.is_some() {
            return Err(de::Error::duplicate_field("inputs"));
          }
          inputs = Some(map.next_value()?);
        }
      }
    }
    let launch = launch.ok_or_else(|| de::Error::missing_field("launch"))?;
    let inputs = inputs.ok_or_else(|| de::Error::missing_field("inputs"))?;
    Ok(Tape::from_parts(launch, inputs))
  }

  fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Tape, A::Error> {
    let version: u64 = seq
      .next_element()?
      .ok_or_else(|| de::Error::invalid_length(0, &self))?;
    check_version(version)?;
    let launch: Option<Launch> = seq
      .next_element()?
      .ok_or_else(|| de::Error::invalid_length(1, &self))?;
    check_launch(launch.as_ref())?;
    let inputs: Vec<(u64, Taped)> = seq
      .next_element()?
      .ok_or_else(|| de::Error::invalid_length(2, &self))?;
    if seq.next_element::<de::IgnoredAny>()?.is_some() {
      return Err(de::Error::invalid_length(4, &self));
    }
    Ok(Tape::from_parts(launch, inputs))
  }
}

enum FirstKey {
  Version,
  Other,
}

impl<'de> Deserialize<'de> for FirstKey {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_identifier(FirstKeyVisitor)
  }
}

struct FirstKeyVisitor;

impl Visitor<'_> for FirstKeyVisitor {
  type Value = FirstKey;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("`version`")
  }

  fn visit_str<E: de::Error>(self, name: &str) -> Result<FirstKey, E> {
    if name == "version" {
      Ok(FirstKey::Version)
    } else {
      Ok(FirstKey::Other)
    }
  }
}

enum TapeField {
  Version,
  Launch,
  Inputs,
}

impl<'de> Deserialize<'de> for TapeField {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_identifier(TapeFieldVisitor)
  }
}

struct TapeFieldVisitor;

impl Visitor<'_> for TapeFieldVisitor {
  type Value = TapeField;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("`version`, `launch`, or `inputs`")
  }

  fn visit_str<E: de::Error>(self, name: &str) -> Result<TapeField, E> {
    match name {
      "version" => Ok(TapeField::Version),
      "launch" => Ok(TapeField::Launch),
      "inputs" => Ok(TapeField::Inputs),
      _ => Err(E::unknown_field(name, TAPE_FIELDS)),
    }
  }
}

/// The supervisor's launch parameters as written to a tape document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Launch {
  pub(crate) label: Utf8Bytes,
  pub(crate) width: NonZeroU32,
  pub(crate) tasks: bool,
  pub(crate) restart_limit: u32,
  pub(crate) backoff: u64,
  pub(crate) max_backoff: u64,
  pub(crate) stall_notice: Option<u64>,
  pub(crate) stall_timeout: [Option<TapedLimit>; 4],
  pub(crate) build_timeout: [Option<TapedLimit>; 4],
  pub(crate) sample_period: u64,
}

impl Launch {
  /// Builds a taped launch from the supervisor's own parts.
  pub(crate) fn of(parts: (&Utf8Bytes, MemberKind, &Numbers, usize)) -> Self {
    let (label, kind, numbers, width) = parts;
    let Numbers {
      restart_limit,
      backoff,
      max_backoff,
      stall_notice,
      stall_timeout,
      build_timeout,
      sample_period,
    } = numbers;
    let tasks = match kind {
      MemberKind::Thread => false,
      MemberKind::Task => true,
    };
    let width = NonZeroU32::new(u32::try_from(width).unwrap_or(u32::MAX))
      .expect("a team always has at least one member");
    Self {
      label: label.clone(),
      width,
      tasks,
      restart_limit: *restart_limit,
      backoff: nanos(*backoff),
      max_backoff: nanos(*max_backoff),
      stall_notice: stall_notice.map(nanos),
      stall_timeout: tape_tiered(stall_timeout),
      build_timeout: tape_tiered(build_timeout),
      sample_period: nanos(*sample_period),
    }
  }

  /// Reconstructs the label, numbers, width, and member kind for [`Supervisor::over`].
  fn into_parts(self) -> (Utf8Bytes, Numbers, NonZeroUsize, MemberKind) {
    let numbers = Numbers {
      restart_limit: self.restart_limit,
      backoff: Duration::from_nanos(self.backoff),
      max_backoff: Duration::from_nanos(self.max_backoff),
      stall_notice: self.stall_notice.map(Duration::from_nanos),
      stall_timeout: untape_tiered(self.stall_timeout),
      build_timeout: untape_tiered(self.build_timeout),
      sample_period: Duration::from_nanos(self.sample_period),
    };
    let width = NonZeroUsize::new(usize::try_from(self.width.get()).unwrap_or(usize::MAX))
      .expect("a nonzero u32 fits in a nonzero usize");
    let kind = if self.tasks {
      MemberKind::Task
    } else {
      MemberKind::Thread
    };
    (self.label, numbers, width, kind)
  }
}

/// Encodes all four tiers of a [`Tiered<Limit>`].
fn tape_tiered(tiered: &Tiered<Limit>) -> [Option<TapedLimit>; 4] {
  [
    tiered.written(Tier::Default).map(TapedLimit::from),
    tiered.written(Tier::Declaration).map(TapedLimit::from),
    tiered.written(Tier::Document).map(TapedLimit::from),
    tiered.written(Tier::Live).map(TapedLimit::from),
  ]
}

/// Reconstructs a [`Tiered<Limit>`] from its four recorded tiers.
fn untape_tiered(tiers: [Option<TapedLimit>; 4]) -> Tiered<Limit> {
  let [default, declaration, document, live] = tiers;
  let mut tiered = Tiered::new(
    default
      .map(Limit::from)
      .expect("the default tier of a taped limit is always present"),
  );
  if let Some(limit) = declaration {
    tiered = tiered.with(Tier::Declaration, Limit::from(limit));
  }
  if let Some(limit) = document {
    tiered = tiered.with(Tier::Document, Limit::from(limit));
  }
  if let Some(limit) = live {
    tiered = tiered.with(Tier::Live, Limit::from(limit));
  }
  tiered
}

type TapedMember = (u32, u64);

const fn tape_member(member: Member) -> TapedMember {
  (member.index().get(), member.generation().get())
}

const fn untape_member((index, generation): TapedMember) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum TapedLimit {
  After(u64),
  Unlimited,
}

impl From<Limit> for TapedLimit {
  fn from(limit: Limit) -> Self {
    match limit {
      Limit::After(duration) => Self::After(nanos(duration)),
      Limit::Unlimited => Self::Unlimited,
    }
  }
}

impl From<TapedLimit> for Limit {
  fn from(limit: TapedLimit) -> Self {
    match limit {
      TapedLimit::After(duration) => Self::After(Duration::from_nanos(duration)),
      TapedLimit::Unlimited => Self::Unlimited,
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum TapedUnbuilt {
  Later(Utf8Bytes),
  Never(Utf8Bytes),
  Panicked(Utf8Bytes),
}

impl From<&Result<Unbuilt<Utf8Bytes>, Utf8Bytes>> for TapedUnbuilt {
  fn from(outcome: &Result<Unbuilt<Utf8Bytes>, Utf8Bytes>) -> Self {
    match outcome {
      Ok(Unbuilt::Later(reason)) => Self::Later(reason.clone()),
      Ok(Unbuilt::Never(reason)) => Self::Never(reason.clone()),
      Err(reason) => Self::Panicked(reason.clone()),
    }
  }
}

impl From<TapedUnbuilt> for Result<Unbuilt<Utf8Bytes>, Utf8Bytes> {
  fn from(outcome: TapedUnbuilt) -> Self {
    match outcome {
      TapedUnbuilt::Later(reason) => Ok(Unbuilt::Later(reason)),
      TapedUnbuilt::Never(reason) => Ok(Unbuilt::Never(reason)),
      TapedUnbuilt::Panicked(reason) => Err(reason),
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TapedLossKind {
  Panicked,
  Declared,
  Crashed,
  Unbuilt,
  Unspawned,
  Stalled,
  Starved,
  BuildTimedOut,
}

impl From<LossKind> for TapedLossKind {
  fn from(kind: LossKind) -> Self {
    match kind {
      LossKind::Panicked => Self::Panicked,
      LossKind::Declared => Self::Declared,
      LossKind::Crashed => Self::Crashed,
      LossKind::Unbuilt => Self::Unbuilt,
      LossKind::Unspawned => Self::Unspawned,
      LossKind::Stalled => Self::Stalled,
      LossKind::Starved => Self::Starved,
      LossKind::BuildTimedOut => Self::BuildTimedOut,
    }
  }
}

impl From<TapedLossKind> for LossKind {
  fn from(kind: TapedLossKind) -> Self {
    match kind {
      TapedLossKind::Panicked => Self::Panicked,
      TapedLossKind::Declared => Self::Declared,
      TapedLossKind::Crashed => Self::Crashed,
      TapedLossKind::Unbuilt => Self::Unbuilt,
      TapedLossKind::Unspawned => Self::Unspawned,
      TapedLossKind::Stalled => Self::Stalled,
      TapedLossKind::Starved => Self::Starved,
      TapedLossKind::BuildTimedOut => Self::BuildTimedOut,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TapedTurnKind {
  Fresh,
  Suspect,
  Stream,
  Prepare,
  Advance,
}

impl From<TurnKind> for TapedTurnKind {
  fn from(kind: TurnKind) -> Self {
    match kind {
      TurnKind::Fresh => Self::Fresh,
      TurnKind::Suspect => Self::Suspect,
      TurnKind::Stream => Self::Stream,
      TurnKind::Prepare => Self::Prepare,
      TurnKind::Advance => Self::Advance,
    }
  }
}

impl From<TapedTurnKind> for TurnKind {
  fn from(kind: TapedTurnKind) -> Self {
    match kind {
      TapedTurnKind::Fresh => Self::Fresh,
      TapedTurnKind::Suspect => Self::Suspect,
      TapedTurnKind::Stream => Self::Stream,
      TapedTurnKind::Prepare => Self::Prepare,
      TapedTurnKind::Advance => Self::Advance,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TapedStage {
  Work,
  Prepare,
  Advance,
}

impl From<Stage> for TapedStage {
  fn from(stage: Stage) -> Self {
    match stage {
      Stage::Work => Self::Work,
      Stage::Prepare => Self::Prepare,
      Stage::Advance => Self::Advance,
    }
  }
}

impl From<TapedStage> for Stage {
  fn from(stage: TapedStage) -> Self {
    match stage {
      TapedStage::Work => Self::Work,
      TapedStage::Prepare => Self::Prepare,
      TapedStage::Advance => Self::Advance,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TapedStopping {
  Graceful,
  Aborting,
}

impl From<Stopping> for TapedStopping {
  fn from(stopping: Stopping) -> Self {
    match stopping {
      Stopping::Graceful => Self::Graceful,
      Stopping::Aborting => Self::Aborting,
    }
  }
}

impl From<TapedStopping> for Stopping {
  fn from(stopping: TapedStopping) -> Self {
    match stopping {
      TapedStopping::Graceful => Self::Graceful,
      TapedStopping::Aborting => Self::Aborting,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TapedActivity {
  Idle,
  Working,
  Emitting,
  Requesting,
}

impl From<Activity> for TapedActivity {
  fn from(activity: Activity) -> Self {
    match activity {
      Activity::Idle => Self::Idle,
      Activity::Working => Self::Working,
      Activity::Emitting => Self::Emitting,
      Activity::Requesting => Self::Requesting,
    }
  }
}

impl From<TapedActivity> for Activity {
  fn from(activity: TapedActivity) -> Self {
    match activity {
      TapedActivity::Idle => Self::Idle,
      TapedActivity::Working => Self::Working,
      TapedActivity::Emitting => Self::Emitting,
      TapedActivity::Requesting => Self::Requesting,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct TapedReading {
  activity: TapedActivity,
  stage: Option<TapedStage>,
  call: bool,
  door: bool,
  count: u64,
}

impl From<Reading> for TapedReading {
  fn from(reading: Reading) -> Self {
    let Reading {
      activity,
      stage,
      call,
      door,
      count,
    } = reading;
    Self {
      activity: TapedActivity::from(activity),
      stage: stage.map(TapedStage::from),
      call,
      door,
      count,
    }
  }
}

impl From<TapedReading> for Reading {
  fn from(reading: TapedReading) -> Self {
    let TapedReading {
      activity,
      stage,
      call,
      door,
      count,
    } = reading;
    Self {
      activity: Activity::from(activity),
      stage: stage.map(Stage::from),
      call,
      door,
      count,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct TapedRun {
  woken: bool,
  in_poll: bool,
  polls: u64,
}

impl From<Run> for TapedRun {
  fn from(run: Run) -> Self {
    let Run {
      woken,
      in_poll,
      polls,
    } = run;
    Self {
      woken,
      in_poll,
      polls,
    }
  }
}

impl From<TapedRun> for Run {
  fn from(run: TapedRun) -> Self {
    let TapedRun {
      woken,
      in_poll,
      polls,
    } = run;
    Self {
      woken,
      in_poll,
      polls,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct TapedSample {
  member: TapedMember,
  heartbeat: TapedReading,
  run: TapedRun,
  parked: bool,
  turns: u64,
  in_hand: u64,
}

impl From<Sample> for TapedSample {
  fn from(sample: Sample) -> Self {
    let Sample {
      member,
      heartbeat,
      run,
      parked,
      turns,
      in_hand,
    } = sample;
    Self {
      member: tape_member(member),
      heartbeat: TapedReading::from(heartbeat),
      run: TapedRun::from(run),
      parked,
      turns,
      in_hand: u64::try_from(in_hand).unwrap_or(u64::MAX),
    }
  }
}

impl From<TapedSample> for Sample {
  fn from(sample: TapedSample) -> Self {
    let TapedSample {
      member,
      heartbeat,
      run,
      parked,
      turns,
      in_hand,
    } = sample;
    Self {
      member: untape_member(member),
      heartbeat: Reading::from(heartbeat),
      run: Run::from(run),
      parked,
      turns,
      in_hand: usize::try_from(in_hand).unwrap_or(usize::MAX),
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TapedTimer {
  Rebuild(u32),
  Sample,
  Deadline,
  Grace,
  BuildTimeout(TapedMember),
}

impl From<Timer> for TapedTimer {
  fn from(timer: Timer) -> Self {
    match timer {
      Timer::Rebuild(index) => Self::Rebuild(index.get()),
      Timer::Sample => Self::Sample,
      Timer::Deadline => Self::Deadline,
      Timer::Grace => Self::Grace,
      Timer::BuildTimeout(member) => Self::BuildTimeout(tape_member(member)),
    }
  }
}

impl From<TapedTimer> for Timer {
  fn from(timer: TapedTimer) -> Self {
    match timer {
      TapedTimer::Rebuild(index) => Self::Rebuild(MemberIndex::new(index)),
      TapedTimer::Sample => Self::Sample,
      TapedTimer::Deadline => Self::Deadline,
      TapedTimer::Grace => Self::Grace,
      TapedTimer::BuildTimeout(member) => Self::BuildTimeout(untape_member(member)),
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TapedChange {
  RestartLimit(u32),
  Backoff(u64),
  MaxBackoff(u64),
  StallNotice(Option<u64>),
  StallTimeout(Option<TapedLimit>),
  BuildTimeout(Option<TapedLimit>),
}

impl From<Change> for TapedChange {
  fn from(change: Change) -> Self {
    match change {
      Change::RestartLimit(limit) => Self::RestartLimit(limit),
      Change::Backoff(backoff) => Self::Backoff(nanos(backoff)),
      Change::MaxBackoff(max_backoff) => Self::MaxBackoff(nanos(max_backoff)),
      Change::StallNotice(notice) => Self::StallNotice(notice.map(nanos)),
      Change::StallTimeout(limit) => Self::StallTimeout(limit.map(TapedLimit::from)),
      Change::BuildTimeout(limit) => Self::BuildTimeout(limit.map(TapedLimit::from)),
    }
  }
}

impl From<TapedChange> for Change {
  fn from(change: TapedChange) -> Self {
    match change {
      TapedChange::RestartLimit(limit) => Self::RestartLimit(limit),
      TapedChange::Backoff(backoff) => Self::Backoff(Duration::from_nanos(backoff)),
      TapedChange::MaxBackoff(max_backoff) => Self::MaxBackoff(Duration::from_nanos(max_backoff)),
      TapedChange::StallNotice(notice) => Self::StallNotice(notice.map(Duration::from_nanos)),
      TapedChange::StallTimeout(limit) => Self::StallTimeout(limit.map(Limit::from)),
      TapedChange::BuildTimeout(limit) => Self::BuildTimeout(limit.map(Limit::from)),
    }
  }
}

/// Private wire vocabulary for every [`Input`] and [`Fact`] fed to the supervisor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum Taped {
  Built(TapedMember),
  Unbuilt {
    member: TapedMember,
    outcome: TapedUnbuilt,
  },
  Lost {
    member: TapedMember,
    kind: TapedLossKind,
    turn: TapedTurnKind,
    left: u64,
    blamed: bool,
    explains: Option<TapedMember>,
    reason: Utf8Bytes,
  },
  Crashed(TapedMember),
  Recovered {
    member: TapedMember,
    stage: TapedStage,
  },
  Late(TapedMember),
  Exited {
    member: TapedMember,
    stopping: TapedStopping,
  },
  Flushed(u64),
  FlusherEnded(u64),
  Unspawned {
    member: TapedMember,
    reason: Utf8Bytes,
  },
  Sampled {
    members: Vec<TapedSample>,
    flusher: Option<(u64, TapedRun)>,
    downstream_faults: u32,
  },
  Fenced(TapedMember),
  Fired(TapedTimer),
  Stop {
    stopping: TapedStopping,
    limit: Option<u64>,
    grace: Option<u64>,
  },
  Changed(TapedChange),
}

impl From<&Input> for Taped {
  fn from(input: &Input) -> Self {
    match input {
      Input::Fact(fact) => match fact {
        Fact::Built(member) => Self::Built(tape_member(*member)),
        Fact::Unbuilt(member, outcome) => Self::Unbuilt {
          member: tape_member(*member),
          outcome: TapedUnbuilt::from(outcome),
        },
        Fact::Lost {
          member,
          kind,
          turn,
          left,
          blamed,
          explains,
          reason,
        } => Self::Lost {
          member: tape_member(*member),
          kind: TapedLossKind::from(*kind),
          turn: TapedTurnKind::from(*turn),
          left: u64::try_from(*left).unwrap_or(u64::MAX),
          blamed: *blamed,
          explains: explains.map(tape_member),
          reason: reason.clone(),
        },
        Fact::Crashed(member) => Self::Crashed(tape_member(*member)),
        Fact::Recovered { member, stage } => Self::Recovered {
          member: tape_member(*member),
          stage: TapedStage::from(*stage),
        },
        Fact::Late(member) => Self::Late(tape_member(*member)),
        Fact::Exited { member, stopping } => Self::Exited {
          member: tape_member(*member),
          stopping: TapedStopping::from(*stopping),
        },
        Fact::Flushed(generation) => Self::Flushed(*generation),
        Fact::FlusherEnded(generation) => Self::FlusherEnded(*generation),
      },
      Input::Unspawned { member, reason } => Self::Unspawned {
        member: tape_member(*member),
        reason: reason.clone(),
      },
      Input::Sampled {
        members,
        flusher,
        downstream_faults,
      } => Self::Sampled {
        members: members.iter().copied().map(TapedSample::from).collect(),
        flusher: flusher.map(|(generation, run)| (generation, TapedRun::from(run))),
        downstream_faults: *downstream_faults,
      },
      Input::Fenced(member) => Self::Fenced(tape_member(*member)),
      Input::Fired(timer) => Self::Fired(TapedTimer::from(*timer)),
      Input::Stop {
        stopping,
        limit,
        grace,
      } => Self::Stop {
        stopping: TapedStopping::from(*stopping),
        limit: limit.map(nanos),
        grace: grace.map(nanos),
      },
      Input::Changed(change) => Self::Changed(TapedChange::from(*change)),
    }
  }
}

impl From<Taped> for Input {
  fn from(taped: Taped) -> Self {
    match taped {
      Taped::Built(member) => Self::Fact(Fact::Built(untape_member(member))),
      Taped::Unbuilt { member, outcome } => {
        Self::Fact(Fact::Unbuilt(untape_member(member), outcome.into()))
      }
      Taped::Lost {
        member,
        kind,
        turn,
        left,
        blamed,
        explains,
        reason,
      } => Self::Fact(Fact::Lost {
        member: untape_member(member),
        kind: LossKind::from(kind),
        turn: TurnKind::from(turn),
        left: usize::try_from(left).unwrap_or(usize::MAX),
        blamed,
        explains: explains.map(untape_member),
        reason,
      }),
      Taped::Crashed(member) => Self::Fact(Fact::Crashed(untape_member(member))),
      Taped::Recovered { member, stage } => Self::Fact(Fact::Recovered {
        member: untape_member(member),
        stage: Stage::from(stage),
      }),
      Taped::Late(member) => Self::Fact(Fact::Late(untape_member(member))),
      Taped::Exited { member, stopping } => Self::Fact(Fact::Exited {
        member: untape_member(member),
        stopping: Stopping::from(stopping),
      }),
      Taped::Flushed(generation) => Self::Fact(Fact::Flushed(generation)),
      Taped::FlusherEnded(generation) => Self::Fact(Fact::FlusherEnded(generation)),
      Taped::Unspawned { member, reason } => Self::Unspawned {
        member: untape_member(member),
        reason,
      },
      Taped::Sampled {
        members,
        flusher,
        downstream_faults,
      } => Self::Sampled {
        members: members.into_iter().map(Sample::from).collect(),
        flusher: flusher.map(|(generation, run)| (generation, Run::from(run))),
        downstream_faults,
      },
      Taped::Fenced(member) => Self::Fenced(untape_member(member)),
      Taped::Fired(timer) => Self::Fired(Timer::from(timer)),
      Taped::Stop {
        stopping,
        limit,
        grace,
      } => Self::Stop {
        stopping: Stopping::from(stopping),
        limit: limit.map(Duration::from_nanos),
        grace: grace.map(Duration::from_nanos),
      },
      Taped::Changed(change) => Self::Changed(Change::from(change)),
    }
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
