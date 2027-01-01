//! A team's options, in their tiers, and the words they are written in.

use core::{fmt, num::NonZeroUsize, panic::AssertUnwindSafe, str::FromStr, time::Duration};
use std::panic::{catch_unwind, resume_unwind};

use jiff::fmt::{
  StdFmtWrite,
  friendly::{SpanParser, SpanPrinter},
};
use packvec::Utf8Bytes;
use typenum::{Sum, U2};

use crate::catch::discard;

/// A pooled team's batch cap for a lane, where none is written: one item.
pub const DEFAULT_BATCH: NonZeroUsize = NonZeroUsize::MIN;

/// The consecutive losses at which a member retires.
pub const DEFAULT_RESTART_LIMIT: u32 = 5;

/// The wait before the second rebuild in a row. It doubles at each rebuild in a row after it.
pub const DEFAULT_BACKOFF: Duration = Duration::from_secs(1);

/// The longest wait before a rebuild.
pub const DEFAULT_MAX_BACKOFF: Duration = Duration::from_secs(60);

/// How long a member may be silent before it is reported. A notice only reports.
pub const DEFAULT_STALL_NOTICE: Duration = Duration::from_secs(30);

/// How often the supervisor reads every member's heartbeat.
pub const DEFAULT_SAMPLE_PERIOD: Duration = Duration::from_secs(1);

/// How many blamed fingerprints a team remembers.
pub const DEFAULT_QUARANTINE: usize = 1024;

/// How many released scopes a keyed or a pipelined team remembers.
pub const DEFAULT_RELEASED_SCOPES: usize = 1024;

/// How many members a team has: a number, or a formula over the machine's cores.
///
/// It has no default: each team kind states its own. A formula is a decision, and the number it
/// becomes is read at `resolve`, so one options value means one thing on every machine. Each
/// member's index is a `u32`, so a team has at most 2^32 members: `resolve` refuses a width past
/// that, of any form, as [`ResolveError::WidthTooLarge`].
///
/// # Its document
///
/// Behind the `serde` feature a width is a map of one entry, in JSON, YAML and TOML alike: `fixed`,
/// a number above zero, or `cores`, a [`Share`]'s map. A bare number is refused, and so is a map of
/// no entry or of two.
///
/// ```toml
/// width = { cores = { per = 2, at_most = 4 } }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Width {
  /// So many members.
  Fixed(NonZeroUsize),
  /// One member per so many cores, at most so many: the machine's cores over the share's `per`,
  /// rounded down, and at least one.
  Cores(Share),
}

impl Width {
  /// How many members this width is on `machine`: refused where its last member's index, the
  /// width less one, cannot be a `u32`.
  pub(crate) fn resolve(self, machine: &Machine) -> Result<NonZeroUsize, ResolveError> {
    let width = match self {
      Self::Fixed(width) => width,
      Self::Cores(share) => {
        let width = NonZeroUsize::new(machine.cores.get() / share.per).unwrap_or(NonZeroUsize::MIN);
        share.at_most.map_or(width, |at_most| width.min(at_most))
      }
    };
    if u32::try_from(width.get() - 1).is_err() {
      return Err(ResolveError::WidthTooLarge);
    }
    Ok(width)
  }
}

/// One member per so many cores, at most so many.
///
/// # Its document
///
/// Behind the `serde` feature a share is a map of `per`, a number above zero, which is required,
/// and `at_most`, a number above zero or the word `unlimited`, which may be left out and then sets
/// no most. A `null` is refused, and so is an unknown field. Both fields are written.
///
/// ```toml
/// cores = { per = 2, at_most = "unlimited" }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Share {
  per: NonZeroUsize,
  at_most: Option<NonZeroUsize>,
}

impl Share {
  /// One member per `per` cores, with no most.
  pub const fn new(per: NonZeroUsize) -> Self {
    Self { per, at_most: None }
  }

  /// The same share, with at most `n` members.
  #[must_use]
  pub const fn at_most(self, n: NonZeroUsize) -> Self {
    Self {
      at_most: Some(n),
      ..self
    }
  }
}

/// The machine a team is resolved against: how many cores it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Machine {
  cores: NonZeroUsize,
}

impl Machine {
  /// This machine, read once: its cores, as `std::thread::available_parallelism` answers, and one
  /// core where that fails.
  pub fn probe() -> Self {
    Self {
      cores: std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN),
    }
  }

  /// A machine of `cores` cores.
  pub const fn with_cores(cores: NonZeroUsize) -> Self {
    Self { cores }
  }
}

/// The word a limit with no time is written as.
const UNLIMITED: &str = "unlimited";

/// A time limit, as one tier writes it: a time, or unlimited by name.
///
/// The crate has no default for either of a team's two timeouts: only a team kind knows how long
/// its body may honestly be silent, and how long its state may honestly take to build.
///
/// Its text is the word `unlimited`, or a duration in `jiff`'s friendly format: `30s`, `2m`,
/// `1h 30m`, `500ms`, and `0s` for zero. [`FromStr`] reads `5min` too, and [`Display`] writes
/// `5m`. [`FromStr`] refuses the word `none`, an empty text and the word `null`, each by name, so
/// that none of them reads as no limit. Words are matched exactly, and nothing is trimmed. Behind
/// the `serde` feature a limit is that one string.
///
/// [`Display`]: fmt::Display
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Limit {
  /// The limit is this long.
  After(Duration),
  /// There is no limit. It is written by name, and never read from an absence.
  Unlimited,
}

impl fmt::Display for Limit {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::After(duration) => SpanPrinter::new()
        .print_unsigned_duration(duration, StdFmtWrite(f))
        .map_err(|_| fmt::Error),
      Self::Unlimited => f.write_str(UNLIMITED),
    }
  }
}

impl FromStr for Limit {
  type Err = ParseLimitError;

  fn from_str(text: &str) -> Result<Self, Self::Err> {
    match text {
      UNLIMITED => Ok(Self::Unlimited),
      "none" => Err(ParseLimitError::word_none()),
      "" => Err(ParseLimitError::empty()),
      "null" => Err(ParseLimitError::word_null()),
      _ => SpanParser::new()
        .parse_unsigned_duration(text)
        .map(Self::After)
        .map_err(ParseLimitError::not_a_duration),
    }
  }
}

/// Why a text is no [`Limit`]: the word `none`, an empty text, the word `null`, or a text that is
/// neither `unlimited` nor a duration in `jiff`'s friendly format. Each has a message of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseLimitError {
  kind: Refusal,
}

/// Which text a [`ParseLimitError`] refused.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Refusal {
  /// The word `none`.
  WordNone,
  /// An empty text.
  Empty,
  /// The word `null`, or a unit or a `None` where a limit was asked for.
  WordNull,
  /// A text that `jiff` refused as a duration, with `jiff`'s own message.
  NotADuration(Utf8Bytes),
}

impl ParseLimitError {
  const fn word_none() -> Self {
    Self {
      kind: Refusal::WordNone,
    }
  }

  const fn empty() -> Self {
    Self {
      kind: Refusal::Empty,
    }
  }

  const fn word_null() -> Self {
    Self {
      kind: Refusal::WordNull,
    }
  }

  fn not_a_duration(error: jiff::Error) -> Self {
    Self {
      kind: Refusal::NotADuration(Utf8Bytes::from(error.to_string())),
    }
  }
}

impl fmt::Display for ParseLimitError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.kind {
      Refusal::WordNone => f.write_str("`none` is not a limit: write `unlimited`"),
      Refusal::Empty => {
        f.write_str("an empty text is not a limit: write `unlimited`, or a duration")
      }
      Refusal::WordNull => f.write_str("`null` is not a limit: write `unlimited`, or a duration"),
      Refusal::NotADuration(reason) => {
        write!(f, "neither `unlimited` nor a duration: {reason}")
      }
    }
  }
}

impl std::error::Error for ParseLimitError {}

/// Where an option's value is written, lowest first. A higher tier's word stands over a lower
/// one's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, vitrina::View)]
#[view(view = none)]
#[non_exhaustive]
pub enum Tier {
  /// The team kind's default: the constructor's own argument.
  Default,
  /// The declaration of the node that uses that team kind.
  Declaration,
  /// The deployment document.
  Document,
  /// A change made while the team runs.
  Live,
}

impl fmt::Display for Tier {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Default => "the team kind's default",
      Self::Declaration => "the declaration",
      Self::Document => "the deployment document",
      Self::Live => "a live change",
    })
  }
}

/// The tiers that a start may write over the team kind's default.
///
/// [`Tier::Live`] is the live tier's alone, and [`Tier::Default`] is the constructor's own
/// argument: neither can be written through this.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, vitrina::View)]
#[view(view = none)]
#[non_exhaustive]
pub enum Override {
  /// The declaration of the node that uses that team kind.
  Declaration,
  /// The deployment document.
  Document,
}

impl From<Override> for Tier {
  fn from(tier: Override) -> Self {
    match tier {
      Override::Declaration => Self::Declaration,
      Override::Document => Self::Document,
    }
  }
}

/// One option as each tier wrote it.
///
/// The first tier always has a word, the constructor's; a higher tier has one, or none. A caller
/// writes the start's tiers through [`TeamOptions`], in any order, and reads each word back here.
/// A tier that is written twice keeps its later word. The highest tier that wrote one decides,
/// and an absence is never read as a word.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tiered<T> {
  default: T,
  declaration: Option<T>,
  document: Option<T>,
  live: Option<T>,
}

impl<T: Copy> Tiered<T> {
  /// The word `tier` wrote, where it wrote one. [`Tier::Default`] always has one.
  pub const fn written(&self, tier: Tier) -> Option<T> {
    match tier {
      Tier::Default => Some(self.default),
      Tier::Declaration => self.declaration,
      Tier::Document => self.document,
      Tier::Live => self.live,
    }
  }

  /// The word of the highest tier that wrote one, with that tier.
  pub const fn effective(&self) -> Effective<T> {
    if let Some(value) = self.live {
      Effective {
        value,
        tier: Tier::Live,
      }
    } else if let Some(value) = self.document {
      Effective {
        value,
        tier: Tier::Document,
      }
    } else if let Some(value) = self.declaration {
      Effective {
        value,
        tier: Tier::Declaration,
      }
    } else {
      Effective {
        value: self.default,
        tier: Tier::Default,
      }
    }
  }

  /// The first tier's word, `default`, and no other.
  pub(crate) const fn new(default: T) -> Self {
    Self {
      default,
      declaration: None,
      document: None,
      live: None,
    }
  }

  /// The same words, with `tier`'s word now `value`.
  pub(crate) const fn with(mut self, tier: Tier, value: T) -> Self {
    match tier {
      Tier::Default => self.default = value,
      Tier::Declaration => self.declaration = Some(value),
      Tier::Document => self.document = Some(value),
      Tier::Live => self.live = Some(value),
    }
    self
  }

  /// The same words, with the live tier's taken away: the highest tier below it decides again.
  pub(crate) const fn without_live(mut self) -> Self {
    self.live = None;
    self
  }
}

/// A value in force, and the tier it came from.
///
/// Its `Display` reads `unlimited (from the deployment document)`, or
/// `3m (from the team kind's default)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Effective<T> {
  value: T,
  tier: Tier,
}

impl<T: Copy> Effective<T> {
  /// The value in force.
  pub const fn value(&self) -> T {
    self.value
  }
}

impl<T> Effective<T> {
  /// The tier that wrote it.
  pub const fn tier(&self) -> Tier {
    self.tier
  }
}

impl<T: fmt::Display> fmt::Display for Effective<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{} (from {})", self.value, self.tier)
  }
}

/// What every team has: its label, its width, the numbers of its supervision, and its two
/// timeouts, in their tiers.
///
/// Three decisions are required, and have no default: the width, and the two timeouts. They are
/// [`new`](Self::new)'s arguments. Every other number has a default, a getter, and a `with_…`. An
/// options value is built, and never edited in place: a running team's numbers change in its
/// live tier.
///
/// # Its document
///
/// Behind the `serde` feature the options are read from a document, and written to one, alike in
/// JSON, YAML and TOML, each field under its getter's name. `width`, `stall_timeout` and
/// `build_timeout` are required, and a document that leaves one out is refused by name. Every other
/// field may be left out, and then takes its default; a `label` left out is the empty label. A
/// `null` is refused by its field's name, never read as a default or as no limit, and so is an
/// unknown field, or one written twice. A duration is a text in `jiff`'s friendly format alone,
/// such as `30s` or `1h 30m`; the stall notice is one, or the word `unlimited` for none. Every
/// field is written, its default included, but `stack_size` where it is the platform's.
///
/// A document's two timeouts are their first tier, the team kind's default: options read from one
/// hold no word at a higher tier. Options in which a declaration or a document wrote a timeout are
/// not written: `Serialize` refuses them by name, since an options value has no form for the tiers.
/// A caller with tiers writes them in code, through
/// [`with_stall_timeout`](Self::with_stall_timeout) and
/// [`with_build_timeout`](Self::with_build_timeout).
///
/// ```toml
/// label = "decode"
/// width = { fixed = 4 }
/// stall_timeout = "30s"
/// build_timeout = "3m"
/// restart_limit = 5
/// stall_notice = "unlimited"
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TeamOptions {
  label: Utf8Bytes,
  width: Width,
  restart_limit: u32,
  backoff: Duration,
  max_backoff: Duration,
  stall_notice: Option<Duration>,
  stall_timeout: Tiered<Limit>,
  build_timeout: Tiered<Limit>,
  sample_period: Duration,
  quarantine: usize,
  stack_size: Option<NonZeroUsize>,
}

/// A copy of `label` that the crate owns. The label handed in is a value of the caller's: the
/// reading of its text, and its drop, are the caller's code. So it is read and let go here, each
/// under a catch: every label that a team keeps, and hands its members and its reports, is the
/// crate's own. A panic of the reading goes on to the caller once the label is let go, and a panic
/// of its drop is discarded, with nobody to tell.
fn owned(label: impl AsRef<str>) -> Utf8Bytes {
  // The closure reads the label alone, and writes nothing of the crate's.
  let copy = catch_unwind(AssertUnwindSafe(|| {
    Utf8Bytes::copy_from_str(label.as_ref())
  }));
  discard(label);
  copy.unwrap_or_else(|panic| resume_unwind(panic))
}

impl TeamOptions {
  /// The options of the team `label`, with its three required decisions: its `width`, and the
  /// team kind's own `stall_timeout` and `build_timeout`, each a time or [`Limit::Unlimited`] by
  /// name. The two timeouts are their first tier, [`Tier::Default`]. See
  /// [`with_stall_timeout`](Self::with_stall_timeout) on how the stall timeout depends on the
  /// runtime's timers.
  ///
  /// `label` names the team in its threads' names and in its events. It is any text: a `&str`, a
  /// `String`, or a value of another crate's that reads as one. The team keeps a copy of its own:
  /// the label handed in is let go here, and a panic of its drop is let go with it. So no drop of a
  /// label that the team, a member or a report holds runs the caller's code, whatever owns the
  /// text of the one handed in.
  ///
  /// ```
  /// use resident::{Limit, TeamOptions, Width};
  ///
  /// let width = Width::Fixed(core::num::NonZeroUsize::MIN);
  /// let name = String::from("decode");
  /// let borrowed = TeamOptions::new(name.as_str(), width, Limit::Unlimited, Limit::Unlimited);
  /// let given = TeamOptions::new(name, width, Limit::Unlimited, Limit::Unlimited);
  /// assert_eq!(borrowed.label(), given.label());
  /// ```
  ///
  /// # Panics
  ///
  /// Where `label` panics as its text is read. The label is let go first.
  pub fn new(
    label: impl AsRef<str>,
    width: Width,
    stall_timeout: Limit,
    build_timeout: Limit,
  ) -> Self {
    Self {
      label: owned(label),
      width,
      restart_limit: DEFAULT_RESTART_LIMIT,
      backoff: DEFAULT_BACKOFF,
      max_backoff: DEFAULT_MAX_BACKOFF,
      stall_notice: Some(DEFAULT_STALL_NOTICE),
      stall_timeout: Tiered::new(stall_timeout),
      build_timeout: Tiered::new(build_timeout),
      sample_period: DEFAULT_SAMPLE_PERIOD,
      quarantine: DEFAULT_QUARANTINE,
      stack_size: None,
    }
  }

  /// The same options, with `tier`'s word for the stall timeout: how long a member may be silent
  /// before it is acted on. A tier written twice keeps its later word.
  ///
  /// The stall timeout is measured by the runtime's timers. On Tokio's multi-thread runtime, a
  /// task that blocks its thread can stop those timers even while other threads are free, until
  /// anything else wakes the runtime. Work that blocks belongs on the blocking pool; Tokio has
  /// `enable_eager_driver_handoff`, behind `tokio_unstable`.
  #[must_use]
  pub fn with_stall_timeout(mut self, tier: Override, timeout: Limit) -> Self {
    self.stall_timeout = self.stall_timeout.with(Tier::from(tier), timeout);
    self
  }

  /// The same options, with `tier`'s word for the build timeout: how long one build of a member
  /// may take. A tier written twice keeps its later word.
  #[must_use]
  pub fn with_build_timeout(mut self, tier: Override, timeout: Limit) -> Self {
    self.build_timeout = self.build_timeout.with(Tier::from(tier), timeout);
    self
  }

  /// How long a member may be silent before it is acted on, as each tier wrote it.
  pub const fn stall_timeout(&self) -> &Tiered<Limit> {
    &self.stall_timeout
  }

  /// How long one build of a member may take, as each tier wrote it: at the launch, and at each
  /// rebuild.
  pub const fn build_timeout(&self) -> &Tiered<Limit> {
    &self.build_timeout
  }

  /// The team's name, in its threads' names and in its events.
  pub const fn label(&self) -> &Utf8Bytes {
    &self.label
  }

  /// How many members the team has.
  pub const fn width(&self) -> Width {
    self.width
  }

  /// The consecutive losses at which a member retires. [`DEFAULT_RESTART_LIMIT`] by default.
  pub const fn restart_limit(&self) -> u32 {
    self.restart_limit
  }

  /// The wait before the second rebuild in a row, which doubles at each rebuild in a row after
  /// it. [`DEFAULT_BACKOFF`] by default.
  pub const fn backoff(&self) -> Duration {
    self.backoff
  }

  /// The longest wait before a rebuild. [`DEFAULT_MAX_BACKOFF`] by default.
  pub const fn max_backoff(&self) -> Duration {
    self.max_backoff
  }

  /// How long a member may be silent before it is reported, and how long a turn may work before
  /// it is reported, once; `None` reports neither. A notice only reports.
  /// [`DEFAULT_STALL_NOTICE`] by default.
  pub const fn stall_notice(&self) -> Option<Duration> {
    self.stall_notice
  }

  /// How often the supervisor reads every member's heartbeat. [`DEFAULT_SAMPLE_PERIOD`] by
  /// default.
  pub const fn sample_period(&self) -> Duration {
    self.sample_period
  }

  /// How many blamed fingerprints the team remembers. [`DEFAULT_QUARANTINE`] by default.
  pub const fn quarantine(&self) -> usize {
    self.quarantine
  }

  /// The stack size of a member's thread; `None`, the default, is the platform's.
  pub const fn stack_size(&self) -> Option<NonZeroUsize> {
    self.stack_size
  }

  /// The same options, with `limit` consecutive losses at which a member retires.
  #[must_use]
  pub fn with_restart_limit(mut self, limit: u32) -> Self {
    self.restart_limit = limit;
    self
  }

  /// The same options, with `backoff` before the second rebuild in a row.
  #[must_use]
  pub fn with_backoff(mut self, backoff: Duration) -> Self {
    self.backoff = backoff;
    self
  }

  /// The same options, with `max_backoff` as the longest wait before a rebuild.
  #[must_use]
  pub fn with_max_backoff(mut self, max_backoff: Duration) -> Self {
    self.max_backoff = max_backoff;
    self
  }

  /// The same options, with `notice` as the stall notice; `None` reports no silence and no long
  /// turn.
  #[must_use]
  pub fn with_stall_notice(mut self, notice: Option<Duration>) -> Self {
    self.stall_notice = notice;
    self
  }

  /// The same options, with `period` between two samples of every heartbeat.
  ///
  /// It is not checked here. Each kind's `resolve` refuses a period of zero, with which the
  /// supervisor would sample with no rest, as [`ResolveError::SamplePeriodZero`]; and one of more
  /// nanoseconds than a `u64` counts, about 584 years, with which the team would never sample, as
  /// [`ResolveError::SamplePeriodTooLong`].
  #[must_use]
  pub fn with_sample_period(mut self, period: Duration) -> Self {
    self.sample_period = period;
    self
  }

  /// The same options, with `quarantine` blamed fingerprints remembered. With 0 the team remembers
  /// none, refuses no item for its content, and asks no body for a `fingerprint`.
  #[must_use]
  pub fn with_quarantine(mut self, quarantine: usize) -> Self {
    self.quarantine = quarantine;
    self
  }

  /// The same options, with `stack_size` as a member thread's stack size; `None` is the
  /// platform's.
  #[must_use]
  pub fn with_stack_size(mut self, stack_size: Option<NonZeroUsize>) -> Self {
    self.stack_size = stack_size;
    self
  }

  /// Refuses a sample period that no team's clock can keep: zero, with which the supervisor would
  /// sample with no rest, and more nanoseconds than the clock counts in a `u64`.
  pub(crate) fn check_sample_period(&self) -> Result<(), ResolveError> {
    if self.sample_period.is_zero() {
      return Err(ResolveError::SamplePeriodZero);
    }
    if u64::try_from(self.sample_period.as_nanos()).is_err() {
      return Err(ResolveError::SamplePeriodTooLong);
    }
    Ok(())
  }
}

/// Options that no team can be made from, refused by name.
#[derive(Debug, Clone, PartialEq, Eq, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum ResolveError {
  /// A lane's batch cap is above its ceiling.
  AboveCeiling(AboveCeiling),
  /// The lanes, as `fairlane` refuses them, in the caller's own lane indices: the vocabulary, the
  /// express order, and a capacity or a depth that no ring can hold.
  ///
  /// A pooled team takes at most 254 lanes, since its channel puts two bands of its own in front
  /// of them, and a keyed or a pipelined team takes 256. More is
  /// [`TooManyLanes`](fairlane::Malformed::TooManyLanes).
  Lanes(fairlane::Malformed),
  /// The suspects lane is too large for a ring: the width times the largest batch ceiling.
  SuspectsTooLarge,
  /// The width is more members than a team can number: each member's index is a `u32`, so a team
  /// has at most 2^32 members, on every machine.
  WidthTooLarge,
  /// The sample period is zero: the supervisor would sample with no rest.
  SamplePeriodZero,
  /// The sample period is longer than a team's clock counts: it counts nanoseconds in a `u64`,
  /// about 584 years.
  SamplePeriodTooLong,
}

impl fmt::Display for ResolveError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::AboveCeiling(above) => fmt::Display::fmt(above, f),
      Self::Lanes(fairlane::Malformed::TooManyLanes) => f.write_str(
        "the lane vocabulary has more lanes than a team takes: a pooled team takes at most 254, \
         and a keyed or a pipelined team 256",
      ),
      Self::Lanes(malformed) => write!(f, "the lanes cannot be made: {malformed}"),
      Self::SuspectsTooLarge => f.write_str(
        "the suspects lane is too large for a ring: the width times the largest batch ceiling",
      ),
      Self::WidthTooLarge => {
        f.write_str("the width is more members than a team can number: at most 4294967296")
      }
      Self::SamplePeriodZero => {
        f.write_str("the sample period is zero: the supervisor would sample with no rest")
      }
      Self::SamplePeriodTooLong => f.write_str(
        "the sample period is longer than a team's clock counts: at most 18446744073709551615 ns, \
         about 584 years",
      ),
    }
  }
}

impl std::error::Error for ResolveError {}

/// A lane's batch cap above its ceiling: the lane's index, its cap, and its ceiling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AboveCeiling {
  lane: usize,
  cap: NonZeroUsize,
  ceiling: NonZeroUsize,
}

impl AboveCeiling {
  /// Lane `lane`'s batch `cap` above its `ceiling`; `None` where the cap is not above it.
  pub(crate) const fn new(lane: usize, cap: NonZeroUsize, ceiling: NonZeroUsize) -> Option<Self> {
    if cap.get() > ceiling.get() {
      Some(Self { lane, cap, ceiling })
    } else {
      None
    }
  }
}

impl fmt::Display for AboveCeiling {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "lane {}'s batch cap of {} is above its ceiling of {}",
      self.lane, self.cap, self.ceiling
    )
  }
}

impl std::error::Error for AboveCeiling {}

/// A lane vocabulary a team can take: every [`fairlane::Lane`] whose lanes, with the two bands a
/// pooled team puts in front of them, can be counted as an array.
///
/// It is implemented for every such vocabulary, and a caller never implements it.
pub trait TeamLane: fairlane::Lane {
  /// The count of a pooled team's bands: this vocabulary's lanes, and the team's own two.
  #[doc(hidden)]
  type Bands: hybrid_array::ArraySize;
}

impl<L> TeamLane for L
where
  L: fairlane::Lane,
  L::N: core::ops::Add<U2>,
  Sum<L::N, U2>: hybrid_array::ArraySize,
{
  type Bands = Sum<L::N, U2>;
}

/// The one lane vocabulary the crate adds: interactive and batch lanes, neither of them express.
///
/// `Interactive` is lane 0, and is served first. `Batch` is lane 1, and the policy keeps it from
/// starving.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, fairlane::Lane, vitrina::View)]
#[view(view = none)]
#[non_exhaustive]
pub enum Priority {
  /// What someone waits for: lane 0, served first.
  Interactive,
  /// What nobody waits for at once: lane 1.
  Batch,
}

#[cfg(feature = "serde")]
pub(crate) mod serde_impls;

#[cfg(test)]
mod tests;
