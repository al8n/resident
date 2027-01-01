//! The team's record of words: what its handles and members write, and what the supervisor's
//! driver reads at each sample.

use core::{convert::Infallible, time::Duration};

use crate::{
  Activity, Effective, Generation, Limit, Loss, MemberIndex, MemberState, Phase, ShutdownReport,
  Stopping, Tiered, Unanswered,
  supervisor::Change,
  sync::{Arc, AtomicBool, AtomicUsize, Mutex, Ordering, lock},
  team::{Finished, Tally},
};

/// The team's record of words: what its handles and its members write, and what the supervisor's
/// driver reads when its sample timer fires. Nothing of it wakes the supervisor.
pub(crate) struct Record {
  pub(crate) stop: Stop,
  pub(crate) changes: Changes,
  /// The end of input: how many tokens of the team's input live.
  pub(crate) inputs: AtomicUsize,
  /// The count of the downstream's panics in a row, on any of its clones.
  pub(crate) faults: AtomicUsize,
  /// How many `finish` hooks returned.
  pub(crate) finished: Finished,
  /// How many claims were settled with each outcome.
  pub(crate) tally: Tally,
  /// Whether a refusal is recorded: what a producer reads first.
  refusing: AtomicBool,
  /// The outcome that every producer answers from the refusal on.
  refusal: Mutex<Option<Unanswered<Infallible>>>,
  /// The team's published snapshot rows, written after each supervisor input.
  published: Mutex<Published>,
  /// How often `sent` wrote the count: what a law reads of it.
  #[cfg(test)]
  pub(crate) clears: AtomicUsize,
}

impl Record {
  /// A record with no stop raised and no change written, and the team's first token of input,
  /// which it answers with it. Every other token is a clone of a token that lives.
  pub(crate) fn new() -> (Arc<Self>, Counted) {
    let record = Arc::new(Self {
      stop: Stop::new(),
      changes: Changes::new(),
      inputs: AtomicUsize::new(1),
      faults: AtomicUsize::new(0),
      finished: Finished::new(),
      tally: Tally::new(),
      refusing: AtomicBool::new(false),
      refusal: Mutex::new(None),
      published: Mutex::new(Published::empty()),
      #[cfg(test)]
      clears: AtomicUsize::new(0),
    });
    let first = Counted {
      record: Arc::clone(&record),
    };
    (record, first)
  }

  /// A panic of the downstream's own code was caught, on any of its clones and on any thread: the
  /// count of its panics in a row moves by one. A count at its top stays there.
  pub(crate) fn faulted(&self) {
    self
      .faults
      .update(Ordering::SeqCst, Ordering::SeqCst, |count| {
        count.saturating_add(1)
      });
  }

  /// A `send` below returned: the row of the downstream's panics ends. The count is read first, and
  /// written only where it is not zero, so that a team whose downstream never panics pays one load
  /// for an output. A panic counted between the two is cleared with the row: a `send` that returned
  /// stands beside it; and one counted after the write is kept.
  pub(crate) fn sent(&self) {
    if self.faults.load(Ordering::SeqCst) != 0 {
      self.faults.store(0, Ordering::SeqCst);
      #[cfg(test)]
      self
        .clears
        .update(Ordering::SeqCst, Ordering::SeqCst, |count| {
          count.saturating_add(1)
        });
    }
  }

  /// The count of the downstream's panics in a row: the driver's reading, once for each sample.
  pub(crate) fn faults(&self) -> usize {
    self.faults.load(Ordering::SeqCst)
  }

  /// The driver's `Refuse`: every producer answers `outcome` from now on. The outcome is written
  /// FIRST, and then the flag is set: so a producer that reads the flag set finds its outcome.
  pub(crate) fn refuse(&self, outcome: Unanswered<Infallible>) {
    let replaced = lock(&self.refusal).replace(outcome);
    drop(replaced);
    self.refusing.store(true, Ordering::SeqCst);
  }

  /// A refusal of `outcome`, where none is recorded; one that is recorded stands.
  pub(crate) fn refuse_where_none(&self, outcome: Unanswered<Infallible>) {
    lock(&self.refusal).get_or_insert(outcome);
    self.refusing.store(true, Ordering::SeqCst);
  }

  /// Whether a refusal is recorded: what a producer reads first, with one load.
  pub(crate) fn is_refusing(&self) -> bool {
    self.refusing.load(Ordering::SeqCst)
  }

  /// The recorded refusal, where one is.
  pub(crate) fn refusal(&self) -> Option<Unanswered<Infallible>> {
    lock(&self.refusal).clone()
  }

  /// Whether the team is ending with no `finish` that has not begun: by an aborting stop, or by its
  /// death. The refusal that says so is written before the team's input is closed, and before any
  /// member is signalled.
  pub(crate) fn is_ended_early(&self) -> bool {
    !matches!(
      &*lock(&self.refusal),
      None | Some(Unanswered::Stopped(Stopping::Graceful))
    )
  }

  /// Writes the published snapshot rows in place, under the record's lock: `write` reads the
  /// supervisor's own state, and calls no code of a caller's.
  pub(crate) fn publish(&self, write: impl FnOnce(&mut Published)) {
    write(&mut lock(&self.published));
  }

  /// Where the published rows' buffer stands: what a law reads of its reuse.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn rows_at(&self) -> usize {
    lock(&self.published).members.as_ptr().addr()
  }

  /// Copies the published snapshot rows under the record's lock.
  pub(crate) fn published(&self) -> Published {
    lock(&self.published).clone()
  }

  /// The stop's report, as the record reads now, with `detached` threads left behind.
  pub(crate) fn report(&self, detached: usize) -> ShutdownReport {
    ShutdownReport::new(self.finished.read(), detached, self.tally.read())
  }

  /// Marks the published phase stopped and returns the last published detached count.
  pub(crate) fn mark_stopped_and_detached(&self) -> usize {
    let mut published = lock(&self.published);
    published.phase = Phase::Stopped;
    published.detached
  }

  /// Returns the lowest member whose published launch row does not yet read as built, or member 0
  /// where every row does.
  pub(crate) fn first_unbuilt_member(&self) -> MemberIndex {
    let published = lock(&self.published);
    published
      .members
      .iter()
      .enumerate()
      .find(|(_, row)| !row.built)
      .map_or(MemberIndex::new(0), |(index, _)| {
        MemberIndex::new(u32::try_from(index).unwrap_or(0))
      })
  }
}

/// The team's published snapshot rows, written by the supervisor's driver after each input and
/// copied by [`Team::snapshot`](crate::Team::snapshot) under the record's lock.
#[derive(Debug, Clone)]
pub(crate) struct Published {
  pub(crate) phase: Phase,
  pub(crate) stall_timeout: Effective<Limit>,
  pub(crate) build_timeout: Effective<Limit>,
  pub(crate) members: Vec<PublishedMember>,
  pub(crate) detached: usize,
}

impl Published {
  /// Empty placeholder published state before launch initialization.
  pub(crate) fn empty() -> Self {
    let unlimited = Tiered::new(Limit::Unlimited).effective();
    Self {
      phase: Phase::Launching,
      stall_timeout: unlimited,
      build_timeout: unlimited,
      members: Vec::new(),
      detached: 0,
    }
  }

  /// Initial launching state for `width` members, written before the supervisor's task is spawned.
  pub(crate) fn initial(
    width: usize,
    stall_timeout: Effective<Limit>,
    build_timeout: Effective<Limit>,
  ) -> Self {
    let members = (0..width)
      .map(|_| PublishedMember {
        state: MemberState::Building,
        built: false,
        generation: Generation::new(0),
        turns: 0,
        items: 0,
        losses: 0,
        consecutive_losses: 0,
        in_hand: 0,
        activity: Activity::Working,
        since: Duration::ZERO,
        turn_for: Duration::ZERO,
        busy_share: 0.0,
        last_loss: None,
        woken_for: None,
        in_poll_for: None,
      })
      .collect();
    Self {
      phase: Phase::Launching,
      stall_timeout,
      build_timeout,
      members,
      detached: 0,
    }
  }
}

#[derive(Debug, Clone)]
pub(crate) struct PublishedMember {
  pub(crate) state: MemberState,
  pub(crate) built: bool,
  pub(crate) generation: Generation,
  pub(crate) turns: u64,
  pub(crate) items: u64,
  pub(crate) losses: u64,
  pub(crate) consecutive_losses: u32,
  pub(crate) in_hand: usize,
  pub(crate) activity: Activity,
  pub(crate) since: Duration,
  pub(crate) turn_for: Duration,
  pub(crate) busy_share: f64,
  pub(crate) last_loss: Option<Loss>,
  pub(crate) woken_for: Option<Duration>,
  pub(crate) in_poll_for: Option<Duration>,
}

/// A stop that was raised: how the team stops, and its limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Raised {
  pub(crate) stopping: Stopping,
  /// A graceful stop's deadline, or none; an aborting stop's grace, where `None` reads as no grace
  /// at all.
  pub(crate) limit: Option<Duration>,
  /// The grace that begins at a graceful stop's deadline, where `None` reads as no grace at all.
  /// `None` beside an aborting stop, whose limit is its grace.
  pub(crate) grace: Option<Duration>,
}

impl Raised {
  /// `self`, merged with `later`, which was raised after it. An aborting stop stands over a
  /// graceful one, with the aborting stop's grace, whichever came first. Of two graceful stops,
  /// the earlier deadline stands, where none is the latest, with its own grace; of two deadlines at
  /// one moment, the one with the shorter grace; and of two aborting stops, the shorter grace. No
  /// grace is the shortest.
  fn merge(self, later: Self) -> Self {
    match (self.stopping, later.stopping) {
      (Stopping::Graceful, Stopping::Aborting) => later,
      (Stopping::Aborting, Stopping::Graceful) => self,
      (Stopping::Graceful, Stopping::Graceful) => match (self.limit, later.limit) {
        (Some(one), Some(other)) if (one, self.grace) <= (other, later.grace) => self,
        (None, _) | (Some(_), Some(_)) => later,
        (Some(_), None) => self,
      },
      (Stopping::Aborting, Stopping::Aborting) => Self {
        stopping: Stopping::Aborting,
        limit: match (self.limit, later.limit) {
          (Some(one), Some(other)) => Some(one.min(other)),
          (Some(_), None) | (None, Some(_)) | (None, None) => None,
        },
        grace: None,
      },
    }
  }
}

/// The stop's flag: one lock around the stop that was raised since the driver last took it.
pub(crate) struct Stop {
  raised: Mutex<Option<Raised>>,
}

impl Stop {
  /// A flag with no stop raised.
  pub(crate) fn new() -> Self {
    Self {
      raised: Mutex::new(None),
    }
  }

  /// Raises `stop`: it is merged into what was raised, in one hold of the lock.
  pub(crate) fn raise(&self, stop: Raised) {
    let mut raised = lock(&self.raised);
    let merged = match *raised {
      Some(before) => before.merge(stop),
      None => stop,
    };
    *raised = Some(merged);
  }

  /// The stop that was raised since the last take, if any: it is answered, and the flag emptied,
  /// in ONE hold of the lock, so that no raise falls between the two.
  pub(crate) fn take(&self) -> Option<Raised> {
    lock(&self.raised).take()
  }
}

impl Default for Stop {
  fn default() -> Self {
    Self::new()
  }
}

/// The live changes: one lock around the last value written of each of the six live numbers,
/// since the driver last took them.
pub(crate) struct Changes {
  pending: Mutex<Pending>,
}

/// The last value written of each live number, where one was.
#[derive(Default)]
struct Pending {
  restart_limit: Option<u32>,
  backoff: Option<Duration>,
  max_backoff: Option<Duration>,
  stall_notice: Option<Option<Duration>>,
  stall_timeout: Option<Option<Limit>>,
  build_timeout: Option<Option<Limit>>,
}

impl Pending {
  /// Each number that was written, as its change, in the order of `Change`'s variants.
  fn into_changes(self) -> impl Iterator<Item = Change> {
    [
      self.restart_limit.map(Change::RestartLimit),
      self.backoff.map(Change::Backoff),
      self.max_backoff.map(Change::MaxBackoff),
      self.stall_notice.map(Change::StallNotice),
      self.stall_timeout.map(Change::StallTimeout),
      self.build_timeout.map(Change::BuildTimeout),
    ]
    .into_iter()
    .flatten()
  }
}

impl Changes {
  pub(crate) fn new() -> Self {
    Self {
      pending: Mutex::new(Pending::default()),
    }
  }

  /// Writes `change`: a later write of one number stands over an earlier one.
  pub(crate) fn write(&self, change: Change) {
    let mut pending = lock(&self.pending);
    match change {
      Change::RestartLimit(limit) => pending.restart_limit = Some(limit),
      Change::Backoff(backoff) => pending.backoff = Some(backoff),
      Change::MaxBackoff(backoff) => pending.max_backoff = Some(backoff),
      Change::StallNotice(notice) => pending.stall_notice = Some(notice),
      Change::StallTimeout(limit) => pending.stall_timeout = Some(limit),
      Change::BuildTimeout(limit) => pending.build_timeout = Some(limit),
    }
  }

  /// Each change written since the last take, which empties them in the same hold of the lock.
  pub(crate) fn take(&self) -> impl Iterator<Item = Change> {
    let pending = core::mem::take(&mut *lock(&self.pending));
    pending.into_changes()
  }
}

impl Default for Changes {
  fn default() -> Self {
    Self::new()
  }
}

/// A token of the team's input: each handle that can still send holds one. Made, or cloned, it
/// adds one to its record's count; dropped, it takes one, and the drop that brings the count to
/// zero raises a graceful stop, with no deadline. A token is made only from one that lives, so a
/// count that reached zero stays there.
pub(crate) struct Counted {
  record: Arc<Record>,
}

impl Clone for Counted {
  fn clone(&self) -> Self {
    // A count at its top stays there, and its end of input is never raised.
    self
      .record
      .inputs
      .update(Ordering::SeqCst, Ordering::SeqCst, |count| {
        count.saturating_add(1)
      });
    Self {
      record: Arc::clone(&self.record),
    }
  }
}

impl Drop for Counted {
  /// The last token's drop raises the end of input.
  fn drop(&mut self) {
    let before = self
      .record
      .inputs
      .update(Ordering::SeqCst, Ordering::SeqCst, |count| {
        count.saturating_sub(1)
      });
    if before == 1 {
      self.record.stop.raise(Raised {
        stopping: Stopping::Graceful,
        limit: None,
        grace: None,
      });
    }
  }
}
