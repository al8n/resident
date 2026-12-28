#![allow(dead_code, reason = "supervisor driver for all team kinds")]
//! What a member, or the flusher, tells its supervisor; and the team's record of words, which its
//! handles write and the supervisor's driver reads.

use core::{
  any::Any, convert::Infallible, fmt, future::pending, marker::PhantomData, mem,
  panic::AssertUnwindSafe, pin::pin, task::Waker, time::Duration,
};
use std::{collections::VecDeque, panic::catch_unwind};

use agnostic_lite::{
  AsyncSpawner, JoinHandle as _, RuntimeLite,
  time::{AsyncSleep as _, Instant as _},
};
use fairlane::Moment;
use futures_channel::{
  mpsc::{UnboundedReceiver, UnboundedSender},
  oneshot,
};
use packvec::Utf8Bytes;

#[cfg(feature = "replay")]
use crate::replay::{Launch, Tape};
use crate::{
  Activity, AsyncBuild, Build, BuildFailure, CallbackKind, CallbackPanic, Claim, Defect,
  Downstream, Effective, Event, Fingerprint, Generation, LaunchFailure, Limit, Loss, LossKind,
  Member, MemberFailure, MemberIndex, MemberState, Observer, Outcome, Phase, Reassignment,
  ShutdownReport, Stopping, TeamOptions, Tiered, Unanswered, Unbuilt, Unstaffed,
  acts::{self, Acts, work_off},
  body::{OnTask, OnThread},
  cell::{DownstreamCell, LateMarks, Owed},
  claim::{Claims, Guarded, LateLends, Lend, discard, dispose, let_go, wake_caught},
  entry::{After, Spent},
  event::{tell, tell_keeping},
  flusher::{self, Flusher, FlusherCell, FlusherGuard, Round, RoundLists},
  heartbeat::{Heartbeat, Reading, RunWord, Sample, Standing},
  held::{Held, release},
  intake::Intake,
  ledger::{Stage, TurnKind},
  member::{
    Caught, ExitGuard, LaunchSlot, Shares, TaskArgs, ThreadArgs, member_loop, task_loop,
    thread_name,
  },
  park::{self, MemberWaker, Pinned, Raced},
  quarantine::Quarantine,
  requests::{ErasedReply, GenRequestCell, RequestCell, ServiceCell},
  stop::StopSignal,
  supervisor::{Action, Change, Input, MemberKind, Supervisor, Timer},
  sync::{Arc, AtomicBool, AtomicU64, AtomicUsize, Mutex, Ordering, lock},
  team::{Finished, Tally},
  ways::{Ends, Ways},
};

/// Sends `fact`, the end fact of a member's or of a flusher's, through `facts`, under a catch: the
/// send wakes the supervisor's receiver, whose waker is its runtime's. A wake that panics comes
/// after the fact is queued, so the fact is never sent again; what the wake panicked with is let go
/// inline, as a held value's drop lets go of its payload. A supervisor that is gone hands the fact
/// back, and it is let go here: it holds nothing of a caller's.
pub(crate) fn send_end(facts: &Held<UnboundedSender<Fact>>, fact: Fact) {
  if let Some(facts) = facts.get() {
    // The closure sends the crate's own fact alone; the wake that may panic runs inside the send.
    let sent = catch_unwind(AssertUnwindSafe(|| {
      let sent = facts.unbounded_send(fact);
      #[cfg(all(test, not(loom)))]
      tests::after_an_end_fact_is_queued();
      drop(sent);
    }));
    if let Err(payload) = sent {
      release(payload);
    }
  }
}

/// What a member, or the flusher, tells its supervisor: a fact, in the past tense.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Fact {
  /// A member's state stands.
  Built(Member),
  /// A build gave no state. `Ok`: what it answered, with its error as text. `Err`: it panicked,
  /// and this is the panic's message.
  Unbuilt(Member, Result<Unbuilt<Utf8Bytes>, Utf8Bytes>),
  /// A member handled the loss of its own state.
  Lost {
    /// Whose state was lost.
    member: Member,
    /// `Panicked`, or `Declared` for the body's own word.
    kind: LossKind,
    /// The kind of the turn: it names the stage the loss is counted on.
    turn: TurnKind,
    /// How many claims the turn still held when its call ended.
    left: usize,
    /// Whether one of them was blamed. The ledger answers whether it blames one; the driver writes
    /// whether the settle that blames it found the claim, since a claim that the supervisor settled
    /// first was blamed by nobody.
    blamed: bool,
    /// The lost state this loss explains: a suspect's, where it was the first of its batch to be
    /// blamed alone. The driver writes it at `Explain`; the ledger leaves `None`.
    explains: Option<Member>,
    /// What was said. The driver writes it; the ledger leaves it empty.
    reason: Utf8Bytes,
  },
  /// A member is gone, and stated no end: a death nothing caught, or the end of a fenced task.
  Crashed(Member),
  /// A stage's first `Ok` since a build that followed a loss.
  Recovered {
    /// Whose stage.
    member: Member,
    /// The stage.
    stage: Stage,
  },
  /// A thread that was out of service returned. Its state is already dropped.
  Late(Member),
  /// A member ended as it was told.
  Exited {
    /// The member.
    member: Member,
    /// Whether it stopped gracefully, or at an abort.
    stopping: Stopping,
  },
  /// The flusher's last flush has returned, or has panicked: the flusher's generation.
  Flushed(u64),
  /// The flusher's exit guard was dropped with no stated end: the flusher's generation.
  FlusherEnded(u64),
}

/// The team's record of words: what its handles and its members write, and what the supervisor's
/// driver reads when its sample timer fires. Nothing of it wakes the supervisor.
pub(crate) struct Record {
  pub(crate) stop: Stop,
  pub(crate) changes: Changes,
  /// The end of input: how many tokens of the team's input live.
  inputs: AtomicUsize,
  /// The count of the downstream's panics in a row, on any of its clones.
  faults: AtomicUsize,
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
  clears: AtomicUsize,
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

/// What one sample read of one member: what the supervisor is told, and whether its downstream
/// cell read vacated, which the driver's sample fills again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Sampled {
  pub(crate) sample: Sample,
  pub(crate) vacated: bool,
  /// The downstream cell read vacated, and may be refilled now: no mark that its generation owed
  /// the team's late marks waits there undrained.
  pub(crate) refill: bool,
}

/// A sample's one reading of `member`, whose count of turns is `turns`, in this order: its
/// `heartbeat`; its `run` word; its cells' words — its `downstream` cell's (read with whether it
/// is vacated and whether `late` marks were drained since its generation last owed them a mark, in
/// one hold of its lock) and its `request` cell's parked-reserve word; its heartbeat again; and
/// what its `claims` hold. It answers the second reading of the heartbeat, and a door's wait as
/// parked only where either cell read a parked wait between two EQUAL readings of the heartbeat: a
/// write between the two says that the member moved, and a wait it parked before that write may be
/// gone.
#[allow(
  clippy::too_many_arguments,
  reason = "one reading of a member's shared words and cells"
)]
pub(crate) fn sample<D, Origin, G: Claim, Res, Rep>(
  member: Member,
  heartbeat: &Heartbeat,
  run: &RunWord,
  downstream: &DownstreamCell<D, Origin>,
  request: &RequestCell<Res, Rep>,
  late: &LateMarks<Origin>,
  claims: &Claims<G>,
  turns: u64,
) -> Sampled {
  let before = heartbeat.read();
  let run = run.read();
  #[cfg(all(test, not(loom)))]
  tests::before_the_cells();
  let word = downstream.word(late);
  let request_parked = request.is_parked();
  let after = heartbeat.read();
  Sampled {
    sample: Sample {
      member,
      heartbeat: after,
      run,
      parked: (word.parked || request_parked) && before == after,
      turns,
      in_hand: claims.in_hand(),
    },
    vacated: word.vacated,
    refill: word.refill,
  }
}

/// A generation's words that its member and its driver share, in ONE allocation: its heartbeat,
/// its stop signal, and its turn, item and hook counts. Its waker, which holds its run word, is the
/// generation's one other allocation of a fixed size: a clone of it may wait in a line or a cell
/// after the generation, and it holds nothing else. The stop signal's list of a body's waits
/// allocates apart, at a body's first wait, and holds those waits' wakers alone.
pub(crate) struct Words {
  heartbeat: Heartbeat,
  stop: StopSignal,
  turns: AtomicU64,
  items: AtomicU64,
  hooks: AtomicU64,
}

impl Words {
  /// The words of a generation that `member` wakes: a build's heartbeat, a stop not raised, and
  /// zero turns, items and hooks.
  pub(crate) fn new(member: Waker) -> Self {
    Self {
      heartbeat: Heartbeat::new(),
      stop: StopSignal::new(member),
      turns: AtomicU64::new(0),
      items: AtomicU64::new(0),
      hooks: AtomicU64::new(0),
    }
  }

  pub(crate) const fn heartbeat(&self) -> &Heartbeat {
    &self.heartbeat
  }

  pub(crate) const fn stop(&self) -> &StopSignal {
    &self.stop
  }

  /// How many turns this generation has begun, as last written by its member.
  pub(crate) fn turns(&self) -> u64 {
    self.turns.load(Ordering::Relaxed)
  }

  /// How many items this generation has taken into its turns, as last written by its member.
  pub(crate) fn items(&self) -> u64 {
    self.items.load(Ordering::Relaxed)
  }

  /// How many turns this generation has begun, and how many `finish`es: whatever its working time is
  /// measured for, each from its own start.
  pub(crate) fn works(&self) -> u64 {
    let hooks = self.hooks.load(Ordering::Relaxed);
    self.turns().saturating_add(hooks)
  }

  /// One `finish` more has begun, as its single member writer says.
  pub(crate) fn count_hook(&self) {
    self.hooks.fetch_add(1, Ordering::Relaxed);
  }

  /// Records the generation's turn count from its single member writer.
  pub(crate) fn store_turns(&self, turns: u64) {
    self.turns.store(turns, Ordering::Relaxed);
  }

  /// Records the generation's item count from its single member writer.
  pub(crate) fn store_items(&self, items: u64) {
    self.items.store(items, Ordering::Relaxed);
  }
}

/// What the supervisor's driver reaches of one generation: its heartbeat; its waker, which holds
/// its run word; its stop signal; its claims; its downstream and request cells; and the cells `C`
/// that are its team's [`Ways`]' own. Each act of the driver's on that generation is one door of it,
/// which the `Sim`'s driver, the models and the team's driver all call: so no order between the
/// driver and a member is written twice.
///
/// No act awaits; none holds a lock of the crate's own while it calls a caller's code; and none
/// drops a caller's value but one: what an act lets go, it puts in the [`Letting`] lists that its
/// caller hands it. The one is a clone of the downstream that rested with a member. It can hold a
/// unit of room that another waits for, so the act that takes it out lets it go itself, under a
/// catch, as its last line: that unit waits for no thread. A clone's drop is bound not to block.
pub(crate) struct Reach<C, G: Claim, D> {
  member: Member,
  words: Arc<Words>,
  waker: std::sync::Arc<MemberWaker>,
  claims: Arc<Claims<G>>,
  cells: Arc<C>,
  downstream: Arc<DownstreamCell<D, G::Origin>>,
  request: Arc<GenRequestCell>,
}

/// What the driver's acts let go of, each kind in a list of its own, for its caller's guard to
/// drop, each under a catch.
pub(crate) struct Letting<G: Claim, D> {
  /// Clones of the downstream: those that a cell refused, and so never rested with a member; and,
  /// until the finish or the teardown that found them has answered, those that rested, the
  /// flusher's and the driver's own.
  pub(crate) clones: Vec<D>,
  /// The origins of items whose `settled` mark was told.
  pub(crate) origins: Vec<G::Origin>,
  /// The claims of a generation that never served, which a reclaim with no outcome found.
  pub(crate) claims: Vec<Guarded<G>>,
  /// The late lends that nobody had worked off before the team's finish: each claim is settled with
  /// its outcome where it is let go, with no mark.
  pub(crate) lends: Vec<Lend<G>>,
  /// Parked reply receivers handed back when a generation's request cell closes.
  pub(crate) replies: Vec<ErasedReply>,
  /// What a caller's code panicked with on the driver's path, once its message was read.
  pub(crate) payloads: Vec<Box<dyn core::any::Any + Send>>,
  /// What goes last of what an act let go, its types erased: the payloads that a sweep took, what a
  /// stream's items held, and what the team's ways own.
  pub(crate) rest: Vec<Spent>,
}

impl<G: Claim, D> Letting<G, D> {
  pub(crate) fn is_empty(&self) -> bool {
    self.clones.is_empty()
      && self.origins.is_empty()
      && self.claims.is_empty()
      && self.lends.is_empty()
      && self.replies.is_empty()
      && self.payloads.is_empty()
      && self.rest.is_empty()
  }

  /// Settles every claim that the lists hold, each under a catch, before anything of a caller's is
  /// let go: the origin of each goes to the origins. Each is counted in `into`. What a `settle`
  /// panicked with goes into `caught`.
  pub(crate) fn settle(&mut self, into: &Tally, caught: &mut Vec<Caught>) {
    for claim in mem::take(&mut self.claims) {
      let outcome = Outcome::Unanswered(Unanswered::Dropped);
      let (owed, after) = claim.settle_for_mark(outcome, into, true, caught);
      self.leave_untold(owed, after);
    }
    for lend in mem::take(&mut self.lends) {
      match lend {
        Lend::Claim(unlent) => {
          if let Some((owed, after, rest)) = unlent.settle(into, caught) {
            self.leave_untold(owed, after);
            self.spend(rest);
          }
        }
        Lend::Spent(spent) => self.spend(spent),
      }
    }
  }

  /// `spent` goes with the rest, where it holds something.
  pub(crate) fn spend(&mut self, spent: Spent) {
    if !spent.is_empty() {
      self.rest.push(spent);
    }
  }

  /// Nobody tells `marks`: what each holds goes to the lists.
  pub(crate) fn leave_marks(&mut self, marks: Vec<Owed<G::Origin>>) {
    for owed in marks {
      owed.goes().leave_to(&mut self.origins, &mut self.rest);
    }
  }

  /// A claim was settled that nobody tells the mark of: the mark goes to the lists, and so does
  /// what its stream left.
  fn leave_untold(&mut self, owed: Owed<G::Origin>, mut after: After<G::Origin>) {
    owed.goes().leave_to(&mut self.origins, &mut self.rest);
    let endings = mem::take(&mut after.endings);
    self
      .origins
      .extend(endings.into_iter().map(|ending| ending.origin));
    self.spend(mem::take(&mut after.spent));
  }
}

impl<G: Claim, D> Drop for Letting<G, D> {
  /// Never unwinds: what the lists still hold, where no guard took it first, is let go here, each
  /// under a catch, with nobody to tell. The claims are settled first: one of a generation that
  /// never served reads `Dropped`, and one that a late lend handed to the team reads its own
  /// outcome. Every value of a caller's goes after them. The stop's report was made before, so what
  /// is settled here is counted for nobody.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    self.settle(&Tally::new(), &mut caught);
    self.clones.drain(..).for_each(discard);
    self.origins.drain(..).for_each(discard);
    self.replies.drain(..).for_each(discard);
    self.payloads.drain(..).for_each(dispose);
    self.rest.clear();
    for caught in caught {
      dispose(caught.into_payload());
    }
  }
}

impl<G: Claim, D> Default for Letting<G, D> {
  fn default() -> Self {
    Self {
      clones: Vec::new(),
      origins: Vec::new(),
      claims: Vec::new(),
      lends: Vec::new(),
      replies: Vec::new(),
      payloads: Vec::new(),
      rest: Vec::new(),
    }
  }
}

/// What an act of the driver's reaches of the whole team: its flusher's waker, its record, and its
/// late lends.
pub(crate) struct TeamWords<'a, G: Claim> {
  pub(crate) flusher: &'a Waker,
  pub(crate) record: &'a Record,
  pub(crate) lends: &'a LateLends<G>,
}

/// How the driver finishes what an act leaves, while its team runs. A mark is told at once, on the
/// driver's own clone, which rests in no cell, and so is called whatever became of a member's or of
/// the flusher's: it reads no act in flight. What was handed to the late lends is worked off, and
/// what goes last goes to the lists.
///
/// The driver's own clone goes at the team's finish: a mark that comes with none stays untold, and
/// goes to the lists.
pub(crate) struct OnDriver<'a, G: Claim, D, O> {
  /// The driver's own clone of the downstream.
  pub(crate) driver: Option<&'a mut D>,
  pub(crate) team: TeamWords<'a, G>,
  pub(crate) letting: &'a mut Letting<G, D>,
  pub(crate) caught: &'a mut Vec<Caught>,
  output: PhantomData<fn() -> O>,
}

impl<'a, G: Claim, D, O> OnDriver<'a, G, D, O> {
  pub(crate) const fn new(
    driver: Option<&'a mut D>,
    team: TeamWords<'a, G>,
    letting: &'a mut Letting<G, D>,
    caught: &'a mut Vec<Caught>,
  ) -> Self {
    Self {
      driver,
      team,
      letting,
      caught,
      output: PhantomData,
    }
  }
}

impl<G: Claim, O, D: Downstream<G::Origin, O>> Acts<G> for OnDriver<'_, G, D, O> {
  fn tell(&mut self, owed: Owed<G::Origin>) {
    let left = match self.driver.as_deref_mut() {
      Some(driver) => {
        let record = self.team.record;
        let (untold, left) =
          acts::tell::<G::Origin, O, D>(driver, owed, None, record, || true, self.caught);
        debug_assert!(untold.is_none(), "the driver's own clone is never closed");
        left
      }
      None => owed.goes(),
    };
    left.leave_to(&mut self.letting.origins, &mut self.letting.rest);
  }

  fn help(&mut self, handed: usize) {
    let TeamWords { lends, record, .. } = self.team;
    work_off(self, lends, &record.tally, handed);
  }

  fn spend(&mut self, spent: Spent) {
    self.letting.spend(spent);
  }

  fn caught(&mut self) -> &mut Vec<Caught> {
    self.caught
  }
}

/// How the driver's drop, and its frame's, finish what an act leaves: each claim is settled, and no
/// mark is told. What is left goes to the lists.
struct OnDrop<'a, G: Claim, D> {
  record: &'a Record,
  lends: &'a LateLends<G>,
  letting: &'a mut Letting<G, D>,
  caught: &'a mut Vec<Caught>,
}

impl<G: Claim, D> Acts<G> for OnDrop<'_, G, D> {
  fn tell(&mut self, owed: Owed<G::Origin>) {
    owed
      .goes()
      .leave_to(&mut self.letting.origins, &mut self.letting.rest);
  }

  fn help(&mut self, handed: usize) {
    let (lends, record) = (self.lends, self.record);
    work_off(self, lends, &record.tally, handed);
  }

  fn spend(&mut self, spent: Spent) {
    self.letting.spend(spent);
  }

  fn caught(&mut self) -> &mut Vec<Caught> {
    self.caught
  }
}

/// What an enlistment answers.
pub(crate) enum Enlisted {
  /// The team's ways enlisted the member, and then its downstream cell was filled.
  Done,
  /// Not yet: the flusher's cell holds no clone yet. Nothing of the generation changed: the clone
  /// went to the lists, for the guard to let go.
  NotYet,
}

/// What a reclaim answers.
#[must_use = "the driver tells its observer"]
pub(crate) struct Reclaimed {
  /// A `Defect`'s text, where a generation that never served held claims.
  pub(crate) defect: Option<&'static str>,
  /// What became of the member's streams, where the team has them.
  pub(crate) reassigned: Option<Reassignment>,
}

impl<C, G: Claim, D> Reach<C, G, D> {
  /// A generation of `member`'s, which `waker` wakes, over its team's own `cells` for it: its words,
  /// its claims, and its downstream and request cells, all new, and its cells empty. The words are
  /// born with the woken mark set, here and nowhere else: so a thread's first park returns at once,
  /// whoever starts the thread.
  pub(crate) fn new(member: Member, waker: std::sync::Arc<MemberWaker>, cells: Arc<C>) -> Self {
    waker.run().wake();
    let words = Arc::new(Words::new(Waker::from(std::sync::Arc::clone(&waker))));
    Self {
      member,
      words,
      waker,
      claims: Arc::new(Claims::new()),
      cells,
      downstream: Arc::new(DownstreamCell::new()),
      request: Arc::new(RequestCell::new()),
    }
  }

  pub(crate) const fn member(&self) -> Member {
    self.member
  }

  pub(crate) const fn words(&self) -> &Arc<Words> {
    &self.words
  }

  pub(crate) fn heartbeat(&self) -> &Heartbeat {
    self.words.heartbeat()
  }

  pub(crate) const fn waker(&self) -> &std::sync::Arc<MemberWaker> {
    &self.waker
  }

  pub(crate) fn stop(&self) -> &StopSignal {
    self.words.stop()
  }

  pub(crate) const fn claims(&self) -> &Arc<Claims<G>> {
    &self.claims
  }

  /// The generation's cells that are its team's ways' own.
  pub(crate) const fn cells(&self) -> &Arc<C> {
    &self.cells
  }

  pub(crate) const fn downstream(&self) -> &Arc<DownstreamCell<D, G::Origin>> {
    &self.downstream
  }

  pub(crate) const fn request(&self) -> &Arc<GenRequestCell> {
    &self.request
  }

  /// The enlistment of `clone`: the team's `way` enlists the member FIRST, and the downstream cell
  /// is filled LAST, whose fill wakes the member that waits on it; that member then finds where its
  /// work comes from. What a cell hands back goes to the lists.
  ///
  /// No member is enlisted before the flusher's cell holds its first clone: until then the answer
  /// is [`Enlisted::NotYet`], nothing changes, and the clone goes to the lists, for the guard to let
  /// go: an answer that its driver drops holds nothing of a caller's. So no member pushes a late
  /// mark while no clone exists to tell it on, and no driver has to remember to wait.
  pub(crate) fn enlist<W, O>(
    &self,
    way: &W,
    flusher: &FlusherCell<D>,
    clone: D,
    acts: &mut OnDriver<'_, G, D, O>,
  ) -> Enlisted
  where
    W: Ways<Cells = C, Claim = G>,
    D: Downstream<G::Origin, O>,
  {
    if flusher.is_never_filled() {
      acts.letting.clones.push(clone);
      return Enlisted::NotYet;
    }
    let waker = Waker::from(std::sync::Arc::clone(&self.waker));
    way.enlist(&self.cells, self.member, &waker, acts);
    if let Err(clone) = self.downstream.fill(clone, acts.caught) {
      acts.letting.clones.push(clone);
    }
    Enlisted::Done
  }

  /// The driver could make no clone for the enlistment, or for a vacated cell's refill: the
  /// team's count of the downstream's panics in `record` moves, once, and the generation's own cells
  /// and its downstream cell are closed empty, which wakes the member: it ends as at a crash. No
  /// claim is closed.
  pub(crate) fn enlist_failed<W: Ways<Cells = C>>(
    &self,
    way: &W,
    record: &Record,
    caught: &mut Vec<Caught>,
  ) {
    record.faulted();
    way.shut(&self.cells, caught);
    if let Some(clone) = self.downstream.close(caught).rested {
      let_go(clone, CallbackKind::Drop, caught);
    }
  }

  /// Closes the generation's cells in the reclaim's order, and touches no claim: a finish's, and
  /// the teardown's, for a generation that no reclaim closed. The clone that rested goes to the
  /// lists, since somebody is still to be answered.
  fn close_cells<W: Ways<Cells = C>>(
    &self,
    way: &W,
    letting: &mut Letting<G, D>,
    caught: &mut Vec<Caught>,
  ) {
    if let Some(clone) = self.downstream.close(caught).rested {
      letting.clones.push(clone);
    }
    self.close_request(letting, caught);
    way.shut(&self.cells, caught);
  }

  /// Closes the request cell. A parked reserve is let go there. A parked reply is withdrawn here,
  /// so that its service works no request that nobody waits for; what it holds of a caller's goes
  /// to the lists.
  fn close_request(&self, letting: &mut Letting<G, D>, caught: &mut Vec<Caught>) {
    if let Some(mut reply) = self.request.close(caught) {
      reply.withdraw(caught);
      letting.replies.push(reply);
    }
  }

  /// A pass: for `Woken`, the team's `way` passes on what waits for the member's take. For every
  /// standing, and only where the downstream cell reads a door's wait parked, a fresh clone, which
  /// `make_clone` makes from the driver's own, under a catch, takes the old one's place; a fresh one
  /// that is refused goes to the lists. Then
  /// the request cell's parked reserve is passed on, and the team's flusher waker is called: always
  /// for `Woken`, and else only where a clone was changed, or where a waiter rests in the member's
  /// downstream cell: for a flush, whose grant, over a downstream that the team's clones share, the
  /// flusher's round uses; or for a clone, which costs a round for nothing. It wakes no member
  /// itself: the cells do.
  /// A clone that panics moves the team's count in its record, and goes into `caught`, as a
  /// `Clone`: that step does nothing more. Last, the old clone is let go here, under a catch: the
  /// unit of room that it may hold goes on in its drop, and waits for no other thread. What that
  /// drop panicked with goes into `caught`, as a `Drop`. What became of the member's streams, where
  /// the team has them, is answered.
  pub(crate) fn pass_on<W, O>(
    &self,
    way: &W,
    standing: Standing,
    make_clone: impl FnOnce(&D) -> D,
    acts: &mut OnDriver<'_, G, D, O>,
  ) -> Option<Reassignment>
  where
    W: Ways<Cells = C, Claim = G>,
    D: Downstream<G::Origin, O>,
  {
    let woken = standing == Standing::Woken;
    let reassigned = if woken {
      way.pass_over(&self.cells, self.member, acts)
    } else {
      None
    };
    let mut passed = None;
    if self.downstream.is_parked()
      && let Some(driver) = acts.driver.as_deref()
    {
      // The closure runs the caller's clone alone, and touches nothing of the crate's.
      match catch_unwind(AssertUnwindSafe(|| make_clone(driver))) {
        Ok(fresh) => match self.downstream.pass_on(fresh, acts.caught) {
          Ok(old) => passed = Some(old),
          Err(fresh) => acts.letting.clones.push(fresh),
        },
        Err(payload) => {
          acts.team.record.faulted();
          acts.caught.push(Caught::new(CallbackKind::Clone, payload));
        }
      }
    }
    self.request.pass_on(acts.caught);
    if woken || passed.is_some() || self.downstream.has_waiter() {
      wake_caught(acts.team.flusher, acts.caught);
    }
    if let Some(old) = passed {
      let_go(old, CallbackKind::Drop, acts.caught);
    }
    reassigned
  }

  /// The generation's reclaim, whole. The downstream cell is closed FIRST. Then the claims are
  /// closed with `outcome`; then the team's `way` is told that the member left; and then each claim
  /// that came back is settled so, and its `settled` mark carries that outcome's fate; and each
  /// mark that a member's settle left owed in its place comes back with them. The way hears of it
  /// between the two: whoever its wakes run reads the member's claims closed, and a settle comes to
  /// a team that has dealt with the member's streams. Where a mark's first place is the one that
  /// the close named for an act in flight, the mark waits in the cell for that act, and every other
  /// is told at once, on `driver`, the driver's own clone. This loop alone reads a mark against the
  /// act in flight, and withholds it: what a generation's claims hold are the items of its own
  /// turn. Whatever else the driver tells, it tells at once. Then what the settles left of the
  /// items' streams is finished. Then the request cell is closed, whose parked reply is withdrawn,
  /// and the generation's own cells; then the team's flusher waker is called. Last, the clone that
  /// rested in the downstream cell is let go here, under a catch, as a pass lets its old one go.
  ///
  /// With no outcome, the claims are closed with `Dropped`, which answers no claim of a generation
  /// that never served; a claim that it does answer goes to the lists, and the answer is a
  /// `Defect`'s text, for the caller to tell.
  pub(crate) fn reclaim<W, O>(
    &self,
    way: &W,
    outcome: Option<Unanswered<Infallible>>,
    acts: &mut OnDriver<'_, G, D, O>,
  ) -> Reclaimed
  where
    W: Ways<Cells = C, Claim = G>,
    D: Downstream<G::Origin, O>,
  {
    let closing = self.downstream.close(acts.caught);
    // The marks that the close found owed in their places, then those of the claims it settles.
    let mut owed = Vec::new();
    let closed_with = outcome.clone().unwrap_or(Unanswered::Dropped);
    let answered = self.claims.close(closed_with, &mut owed);
    let reassigned = way.depart(&self.cells, self.member, outcome.as_ref(), acts);
    let mut defect = None;
    let mut afters = After::default();
    match outcome {
      Some(outcome) => {
        for claim in answered {
          let outcome = Outcome::Unanswered(outcome.cast());
          let tally = &acts.team.record.tally;
          let (mark, after) = claim.settle_for_mark(outcome, tally, true, acts.caught);
          owed.push(mark);
          afters.join(after);
        }
      }
      None => {
        if !answered.is_empty() {
          defect = Some(UNSERVED_CLAIMS);
        }
        acts.letting.claims.extend(answered);
      }
    }
    for owed in owed {
      // The mark of the item that the act in flight names waits in the cell for that act.
      let owed = if closing.in_flight == Some(owed.at()) {
        match self.downstream.withhold(owed) {
          Ok(()) => continue,
          Err(owed) => owed,
        }
      } else {
        owed
      };
      acts.tell(owed);
    }
    afters.finish(acts);
    self.close_request(acts.letting, acts.caught);
    way.shut(&self.cells, acts.caught);
    wake_caught(acts.team.flusher, acts.caught);
    if let Some(clone) = closing.rested {
      let_go(clone, CallbackKind::Drop, acts.caught);
    }
    Reclaimed { defect, reassigned }
  }

  /// A sample of the generation: its one reading, [`sample`], with `turns` for its count of turns
  /// and `finish`es.
  /// Where the downstream cell read vacated, and the team's `late` marks were drained since its
  /// generation last owed them a mark, the act refills it: `make_clone` makes a fresh clone from
  /// the driver's own, under a catch, once the reading has let the cell's lock go; then the cell's
  /// refill, which takes the lock again, reads the late marks' drains again, clears the word, and
  /// wakes the member that waits. A cell whose generation's late batch still waits undrained is
  /// refilled at a later sample: so no generation adds a second batch while its first waits. A
  /// clone that cannot be made is [`enlist_failed`](Self::enlist_failed), which moves the count
  /// once and closes both cells.
  pub(crate) fn sample<W, O>(
    &self,
    way: &W,
    turns: u64,
    make_clone: impl FnOnce(&D) -> D,
    late: &LateMarks<G::Origin>,
    acts: &mut OnDriver<'_, G, D, O>,
  ) -> Sample
  where
    W: Ways<Cells = C, Claim = G>,
    D: Downstream<G::Origin, O>,
  {
    let sampled = sample(
      self.member,
      self.words.heartbeat(),
      self.waker.run(),
      &self.downstream,
      &self.request,
      late,
      &self.claims,
      turns,
    );
    if sampled.refill
      && let Some(driver) = acts.driver.as_deref()
    {
      // The closure runs the caller's clone alone, and touches nothing of the crate's.
      match catch_unwind(AssertUnwindSafe(|| make_clone(driver))) {
        Ok(fresh) => {
          if let Err(fresh) = self.downstream.refill(fresh, late, acts.caught) {
            acts.letting.clones.push(fresh);
          }
        }
        Err(payload) => {
          acts.caught.push(Caught::new(CallbackKind::Clone, payload));
          self.enlist_failed(way, acts.team.record, acts.caught);
        }
      }
    }
    sampled.sample
  }

  /// The driver's fence: its swap of the heartbeat, from `from`. Answers whether it won.
  pub(crate) fn fence(&self, from: Reading) -> bool {
    self.words.heartbeat().fence(from)
  }

  /// The driver's signal: the stop is raised, and THEN the member is woken, and so is each wait of
  /// its doors that was parked with another waker than the member's own. A door puts its wait in, and
  /// THEN reads the stop: so either the signal finds the wait, or the door finds the stop raised.
  /// What a waker panicked with goes into `caught`, as a `Waker`.
  pub(crate) fn signal(&self, caught: &mut Vec<Caught>) {
    self.words.stop().raise(caught);
    let member = Waker::from(std::sync::Arc::clone(&self.waker));
    self.request.rouse(&member, caught);
    self.downstream.rouse(&member, caught);
  }
}

/// What the `Defect` of a reclaim with no outcome says, where it found claims.
pub(crate) const UNSERVED_CLAIMS: &str =
  "a reclaim with no outcome found claims in the hands of a generation that never served";

/// Drops `value` under a catch, telling `observer` as [`CallbackKind::Drop`] if its destructor
/// panics.
fn drop_telling<V>(value: V, observer: &Held<std::sync::Arc<dyn Observer>>) {
  // The closure owns `value` alone; an unwind leaves no crate state half written.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
    let panicked = CallbackPanic::caught(CallbackKind::Drop, payload);
    if let Some(observer) = observer.get() {
      tell(&**observer, &Event::CallbackPanicked(panicked));
    }
  }
}

/// Lets go what `spent` holds, each under a catch, telling `observer` each panic of a drop.
fn spend_telling(spent: Spent, observer: &Held<std::sync::Arc<dyn Observer>>) {
  let mut caught = Vec::new();
  spent.let_go(&mut caught);
  for item in caught {
    tell_guard_caught(observer, item);
  }
}

/// Tells `observer` about one caught panic produced while settling claims inside a guard.
fn tell_guard_caught(observer: &Held<std::sync::Arc<dyn Observer>>, caught: Caught) {
  let call = caught.call;
  let panicked = CallbackPanic::caught(call, caught.into_payload());
  if let Some(observer) = observer.get() {
    tell(&**observer, &Event::CallbackPanicked(panicked));
  }
}

/// Hands `guard` to a thread of `R`'s blocking pool, which drops it. Where that door panics, the
/// refused job lets the guard go here, and `observer` is told once, as [`CallbackKind::Waker`]. The
/// panic's payload is let go in place, and never kept for a later guard: the door that would take
/// it is the one that failed.
fn drop_on_the_pool<R: RuntimeLite, V: Send + 'static>(guard: V, observer: &dyn Observer) {
  // The closure owns the guard alone; the runtime's own code runs inside.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
    R::spawn_blocking(move || drop(guard)).detach();
  })) {
    let panicked = CallbackPanic::caught(CallbackKind::Waker, payload);
    tell(observer, &Event::CallbackPanicked(panicked));
  }
}

/// What the supervisor's driver hands to `R::spawn_blocking` so that no caller destructor runs on
/// the supervisor's task, but that of a clone of the downstream that rested with a member, or was
/// the driver's or the flusher's own: see [`Reach`].
///
/// Its `Drop` settles every unserved claim and late lend; then it lets every downstream clone go,
/// before any other value of a caller's; then origins, parked replies, the rest of what the driver's
/// acts let go, untaken build errors, caught panic payloads, the build factory, and what the team's
/// producers share — each under a catch of its own, telling the observer any panic — and lets the
/// observer go last.
pub(crate) struct Guard<G: Claim, D, E = (), B = ()> {
  letting: Letting<G, D>,
  build_errors: Vec<BuildFailure<E>>,
  build: Option<std::sync::Arc<B>>,
  last: Option<Box<dyn Any + Send>>,
  observer: Held<std::sync::Arc<dyn Observer>>,
}

impl<G: Claim, D, E, B> Guard<G, D, E, B> {
  /// Builds a guard over everything one driver step or finish let go of.
  pub(crate) fn new(
    letting: Letting<G, D>,
    build_errors: Vec<BuildFailure<E>>,
    build: Option<std::sync::Arc<B>>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self {
      letting,
      build_errors,
      build,
      last: None,
      observer: Held::new(observer),
    }
  }

  /// Attaches what the team's producers share, to be dropped on the blocking thread at finish.
  pub(crate) fn with_last(mut self, last: Box<dyn Any + Send>) -> Self {
    self.last = Some(last);
    self
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.letting.is_empty()
      && self.build_errors.is_empty()
      && self.build.is_none()
      && self.last.is_none()
  }
}

impl<G: Claim, D> Guard<G, D> {
  /// Builds a guard over `letting` alone, with no build errors, or build factory.
  pub(crate) fn from_letting(
    letting: Letting<G, D>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self::new(letting, Vec::new(), None, observer)
  }
}

impl<G: Claim, D, E, B> Drop for Guard<G, D, E, B> {
  /// Never unwinds: every claim left is settled; then every downstream clone goes, before any other
  /// value of a caller's; then the rest, each under a catch of its own; the observer goes last. The
  /// stop's report was made before, so what is settled here is counted for nobody.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    self.letting.settle(&Tally::new(), &mut caught);
    for item in caught {
      tell_guard_caught(&self.observer, item);
    }
    for clone in self.letting.clones.drain(..) {
      drop_telling(clone, &self.observer);
    }
    for origin in self.letting.origins.drain(..) {
      drop_telling(origin, &self.observer);
    }
    for reply in self.letting.replies.drain(..) {
      let mut caught = Vec::new();
      reply.drop_catching(&mut caught);
      for item in caught {
        tell_guard_caught(&self.observer, item);
      }
    }
    for spent in self.letting.rest.drain(..) {
      spend_telling(spent, &self.observer);
    }
    for error in self.build_errors.drain(..) {
      drop_telling(error, &self.observer);
    }
    for payload in self.letting.payloads.drain(..) {
      drop_telling(payload, &self.observer);
    }
    if let Some(build) = self.build.take() {
      drop_telling(build, &self.observer);
    }
    if let Some(last) = self.last.take() {
      drop_telling(last, &self.observer);
    }
    if let Some(observer) = self.observer.take() {
      discard(observer);
    }
  }
}

/// What the flusher's task hands to `R::spawn_blocking` so spent origins, what a stream's items
/// held besides, and caught panic payloads are dropped off the runtime's async workers.
pub(crate) struct FlusherDropGuard<Origin> {
  origins: Vec<Origin>,
  rest: Vec<Spent>,
  payloads: Vec<Box<dyn Any + Send>>,
  observer: Held<std::sync::Arc<dyn Observer>>,
}

impl<Origin> FlusherDropGuard<Origin> {
  /// Builds a guard over spent `origins`, the `rest` that a stream's items held, and caught
  /// `payloads`.
  pub(crate) fn new(
    origins: Vec<Origin>,
    rest: Vec<Spent>,
    payloads: Vec<Box<dyn Any + Send>>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self {
      origins,
      rest,
      payloads,
      observer: Held::new(observer),
    }
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.origins.is_empty() && self.rest.is_empty() && self.payloads.is_empty()
  }
}

impl<Origin> Drop for FlusherDropGuard<Origin> {
  fn drop(&mut self) {
    for origin in self.origins.drain(..) {
      drop_telling(origin, &self.observer);
    }
    for spent in self.rest.drain(..) {
      spend_telling(spent, &self.observer);
    }
    for payload in self.payloads.drain(..) {
      drop_telling(payload, &self.observer);
    }
    if let Some(observer) = self.observer.take() {
      discard(observer);
    }
  }
}

/// What the driver of a team whose ways are `W` reaches of one generation.
type WayReach<W, D> = Reach<<W as Ways>::Cells, <W as Ways>::Claim, D>;
type TaskHandle<R> = <<R as RuntimeLite>::Spawner as AsyncSpawner>::JoinHandle<()>;
/// What the supervisor answers the launch: its refusal holds a build's error, which is held, so
/// that a launch whose future was dropped lets it go under a catch.
pub(crate) type LaunchReply<E> = Result<(), Held<Unstaffed<E>>>;
/// Failure returned by [`DriverMode::spawn`].
pub(crate) enum SpawnError {
  /// OS thread spawn failure (or a NUL byte in the thread label).
  Io(std::io::Error),
  /// Runtime task submission panicked; the payload is retained for disposal off the supervisor.
  Panicked {
    error: std::io::Error,
    payload: Box<dyn Any + Send>,
  },
}

/// Result of starting one generation in a [`DriverMode`].
type Spawned<W, D, R> = Result<(WayReach<W, D>, Option<TaskHandle<R>>), SpawnError>;

/// The supervisor driver's list of armed timers (at most `2w + 3` entries).
#[derive(Debug, Default)]
pub(crate) struct Timers {
  armed: Vec<(Timer, Moment, u64)>,
  seq: u64,
}

impl Timers {
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Arms `timer` for `at`, replacing any prior arming of the same timer.
  pub(crate) fn arm(&mut self, timer: Timer, at: Moment) {
    self.armed.retain(|&(armed, ..)| armed != timer);
    self.seq = self.seq.saturating_add(1);
    self.armed.push((timer, at, self.seq));
  }

  pub(crate) fn disarm(&mut self, timer: Timer) {
    self.armed.retain(|&(armed, ..)| armed != timer);
  }

  /// Takes the earliest armed timer whose moment has arrived (`moment <= now`).
  pub(crate) fn next_due(&mut self, now: Moment) -> Option<(Timer, Moment)> {
    let best = self
      .armed
      .iter()
      .enumerate()
      .filter(|&(_, &(_, moment, _))| moment <= now)
      .min_by_key(|&(_, &(_, moment, seq))| (moment, seq))
      .map(|(index, _)| index)?;
    let (timer, moment, _) = self.armed.swap_remove(best);
    Some((timer, moment))
  }

  /// Computes the runtime instant for the earliest armed timer via checked arithmetic from
  /// `launch`. Returns `None` if no timer is armed or if the earliest moment overflows the
  /// runtime's instant representation.
  pub(crate) fn deadline<Inst: agnostic_lite::time::Instant>(&self, launch: Inst) -> Option<Inst> {
    let earliest = self.armed.iter().map(|&(_, moment, _)| moment).min()?;
    launch.checked_add(Duration::from_nanos(earliest.as_nanos()))
  }
}

/// What the supervisor task holds of its team beside its driver: what ends the team where the
/// runtime drops that task unpolled or mid-run. It is made BEFORE `R::spawn`, and moved into the
/// task with the driver, as a [`FramedDriver`], whose drop runs these acts in its own order, with
/// the driver's: this has no drop of its own. `active` holds until a finish, or that drop, has done
/// them.
pub(crate) struct FrameGuard<E, R: RuntimeLite> {
  pub(crate) active: bool,
  pub(crate) services: Arc<ServiceCell>,
  pub(crate) record: Arc<Record>,
  pub(crate) stops: Vec<Option<Arc<Words>>>,
  pub(crate) member_handles: Vec<Option<(Generation, TaskHandle<R>)>>,
  pub(crate) flusher_handle: Option<TaskHandle<R>>,
  pub(crate) shutdown_tx: Option<oneshot::Sender<ShutdownReport>>,
  pub(crate) launch_tx: Option<oneshot::Sender<LaunchReply<E>>>,
  pub(crate) launch_slots: Vec<Arc<LaunchSlot<E>>>,
}

impl<E, R: RuntimeLite> FrameGuard<E, R> {
  /// Raises every live member's stop signal, collecting any waker panics in `caught`.
  fn raise_stops(&mut self, caught: &mut Vec<Caught>) {
    for words in self.stops.iter().flatten() {
      words.stop().raise(caught);
    }
  }

  /// Closes the launch oneshot, marks the team stopped and detached, and answers any pending
  /// shutdown waiter; only then aborts the remaining task handles, since a runtime whose `abort`
  /// drops a parked future at once runs that task's destructors here. Records any caught waker
  /// panics in `caught`. Never unwinds.
  fn finish_cancelled_into(&mut self, caught: &mut Vec<Caught>) {
    if let Some(tx) = self.launch_tx.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(tx)))
    {
      caught.push(Caught::new(CallbackKind::Waker, payload));
    }
    let detached = self.record.mark_stopped_and_detached();
    if let Some(tx) = self.shutdown_tx.take() {
      let report = self.record.report(detached);
      if let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
        let _ = tx.send(report);
      })) {
        caught.push(Caught::new(CallbackKind::Waker, payload));
      }
    }
    for (_, handle) in self.member_handles.drain(..).flatten() {
      if let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.abort())) {
        caught.push(Caught::new(CallbackKind::Waker, payload));
      }
    }
    if let Some(handle) = self.flusher_handle.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.abort()))
    {
      caught.push(Caught::new(CallbackKind::Waker, payload));
    }
  }
}

/// Active generation slot held by [`Driver`] for one member index.
struct DriverPlace<W: Ways, D> {
  reach: WayReach<W, D>,
  enlisted: bool,
  closed: bool,
}

/// Cumulative per-member counters maintained across generations for published snapshots.
#[derive(Default)]
struct MemberTotals {
  prior_turns: u64,
  prior_items: u64,
  losses: u64,
  last_loss: Option<Loss>,
  samples_total: u64,
  samples_working: u64,
  launch_timed_out: Option<Duration>,
}

/// How [`Driver`] builds and starts one generation of a member, whose work comes from the team's
/// ways `W`: OS threads ([`ThreadMode`]) or runtime tasks ([`TaskMode`]).
// On the trait: clippy 1.101 reads no `allow` on `spawn` itself where its parameter behind a `cfg`
// is in the build.
#[allow(
  clippy::too_many_arguments,
  reason = "`spawn` is one handoff, which bundles the generation's shares"
)]
pub(crate) trait DriverMode<W: Ways> {
  type Build: Send + Sync + 'static;
  type Output;
  type Error: fmt::Display + Send + 'static;

  fn kind() -> MemberKind;

  fn fingerprint(item: &W::Item) -> Option<Fingerprint>;

  /// Starts one generation of `member`, returning its [`Reach`] and, for tasks, its join handle.
  fn spawn<R, D>(
    member: Member,
    options: &TeamOptions,
    way: &W,
    services: Arc<ServiceCell>,
    quarantine: Arc<Quarantine>,
    flusher: Waker,
    late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
    lends: Arc<LateLends<W::Claim>>,
    record: Arc<Record>,
    facts: UnboundedSender<Fact>,
    observer: std::sync::Arc<dyn Observer>,
    build: std::sync::Arc<Self::Build>,
    launch_error: Option<Arc<LaunchSlot<Self::Error>>>,
    #[cfg(all(feature = "test-util", not(loom)))] stepper: Option<
      &std::sync::Arc<crate::stepper::Core>,
    >,
  ) -> Spawned<W, D, R>
  where
    R: RuntimeLite,
    D: Downstream<<W::Claim as Claim>::Origin, Self::Output>;
}

/// [`DriverMode`] for a team of resident OS threads.
pub(crate) struct ThreadMode<B, C>(PhantomData<fn() -> (B, C)>);

impl<B, C, W> DriverMode<W> for ThreadMode<B, C>
where
  B: Build,
  C: OnThread<
      Body = B::State,
      Item = W::Item,
      Answer = <W::Claim as Claim>::Answer,
      Fault = <W::Claim as Claim>::Fault,
      Stream = <W::Intake as Intake>::Stream,
      Made = <W::Intake as Intake>::Made,
    >,
  <W::Claim as Claim>::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
  W: Ways,
{
  type Build = B;
  type Output = C::Output;
  type Error = B::Error;

  fn kind() -> MemberKind {
    MemberKind::Thread
  }

  fn fingerprint(item: &W::Item) -> Option<Fingerprint> {
    C::fingerprint(item)
  }

  fn spawn<R, D>(
    member: Member,
    options: &TeamOptions,
    way: &W,
    services: Arc<ServiceCell>,
    quarantine: Arc<Quarantine>,
    flusher: Waker,
    late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
    lends: Arc<LateLends<W::Claim>>,
    record: Arc<Record>,
    facts: UnboundedSender<Fact>,
    observer: std::sync::Arc<dyn Observer>,
    build: std::sync::Arc<Self::Build>,
    launch_error: Option<Arc<LaunchSlot<Self::Error>>>,
    #[cfg(all(feature = "test-util", not(loom)))] stepper: Option<
      &std::sync::Arc<crate::stepper::Core>,
    >,
  ) -> Spawned<W, D, R>
  where
    R: RuntimeLite,
    D: Downstream<<W::Claim as Claim>::Origin, Self::Output>,
  {
    #[cfg(all(feature = "test-util", not(loom)))]
    let member_waker = if let Some(stepper) = stepper {
      stepper.enroll(member);
      let stepping: std::sync::Arc<dyn crate::park::Stepping> =
        std::sync::Arc::clone(stepper) as std::sync::Arc<dyn crate::park::Stepping>;
      MemberWaker::stepped(stepping, member)
    } else {
      MemberWaker::thread()
    };
    #[cfg(not(all(feature = "test-util", not(loom))))]
    let member_waker = MemberWaker::thread();

    let name = match thread_name(options.label().as_str(), member.index()) {
      Ok(name) => name,
      Err(error) => {
        member_waker.ended();
        return Err(SpawnError::Io(error));
      }
    };

    let reach = Reach::new(
      member,
      std::sync::Arc::clone(&member_waker),
      Arc::new(way.cells()),
    );
    let end_facts = facts.clone();
    let shares = Shares {
      claims: Arc::clone(reach.claims()),
      downstream: Arc::clone(reach.downstream()),
      request: Arc::clone(reach.request()),
      services,
      quarantine,
      suspects: way.suspects(),
      flusher,
      late,
      lends,
      record,
      fingerprint: <Self as DriverMode<W>>::fingerprint,
    };
    let args = ThreadArgs::<B, W::Intake, D> {
      member,
      label: options.label().clone(),
      words: Arc::clone(reach.words()),
      member_waker: std::sync::Arc::clone(&member_waker),
      seed: way.seed(reach.cells(), member),
      shares,
      facts,
      end_facts,
      observer,
      build,
      launch_error,
    };

    let mut builder = std::thread::Builder::new().name(name);
    if let Some(stack_size) = options.stack_size() {
      builder = builder.stack_size(stack_size.get());
    }
    match builder.spawn(move || member_loop::<B, C, _, _>(args)) {
      Ok(_handle) => {
        #[cfg(all(feature = "test-util", not(loom)))]
        if let Some(stepper) = stepper {
          stepper.activate(member);
        }
        Ok((reach, None))
      }
      Err(error) => {
        member_waker.ended();
        Err(SpawnError::Io(error))
      }
    }
  }
}

/// [`DriverMode`] for a team of runtime tasks.
pub(crate) struct TaskMode<B, C>(PhantomData<fn() -> (B, C)>);

impl<B, C, W> DriverMode<W> for TaskMode<B, C>
where
  B: AsyncBuild,
  C: OnTask<
      Body = B::State,
      Item = W::Item,
      Answer = <W::Claim as Claim>::Answer,
      Fault = <W::Claim as Claim>::Fault,
      Stream = <W::Intake as Intake>::Stream,
      Made = <W::Intake as Intake>::Made,
    >,
  <W::Claim as Claim>::Fault: fmt::Display + Send + Sync,
  B::Error: fmt::Display + Send + 'static,
  W: Ways,
  W::Item: Sync,
  W::Intake: Send,
  <W::Intake as Intake>::Stream: Send,
{
  type Build = B;
  type Output = C::Output;
  type Error = B::Error;

  fn kind() -> MemberKind {
    MemberKind::Task
  }

  fn fingerprint(item: &W::Item) -> Option<Fingerprint> {
    C::fingerprint(item)
  }

  fn spawn<R, D>(
    member: Member,
    options: &TeamOptions,
    way: &W,
    services: Arc<ServiceCell>,
    quarantine: Arc<Quarantine>,
    flusher: Waker,
    late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
    lends: Arc<LateLends<W::Claim>>,
    record: Arc<Record>,
    facts: UnboundedSender<Fact>,
    observer: std::sync::Arc<dyn Observer>,
    build: std::sync::Arc<Self::Build>,
    launch_error: Option<Arc<LaunchSlot<Self::Error>>>,
    #[cfg(all(feature = "test-util", not(loom)))] stepper: Option<
      &std::sync::Arc<crate::stepper::Core>,
    >,
  ) -> Spawned<W, D, R>
  where
    R: RuntimeLite,
    D: Downstream<<W::Claim as Claim>::Origin, Self::Output>,
  {
    #[cfg(all(feature = "test-util", not(loom)))]
    let _ = stepper;

    let member_waker = MemberWaker::task();
    let reach = Reach::new(
      member,
      std::sync::Arc::clone(&member_waker),
      Arc::new(way.cells()),
    );
    let exit_guard = ExitGuard::new(
      facts.clone(),
      member,
      MemberKind::Task,
      Arc::clone(reach.words()),
    );
    let shares = Shares {
      claims: Arc::clone(reach.claims()),
      downstream: Arc::clone(reach.downstream()),
      request: Arc::clone(reach.request()),
      services,
      quarantine,
      suspects: way.suspects(),
      flusher,
      late,
      lends,
      record,
      fingerprint: <Self as DriverMode<W>>::fingerprint,
    };
    let args = TaskArgs::<B, W::Intake, D> {
      member,
      label: options.label().clone(),
      words: Arc::clone(reach.words()),
      member_waker,
      seed: way.seed(reach.cells(), member),
      shares,
      facts,
      exit_guard,
      observer,
      build,
      launch_error,
    };
    let future = task_loop::<R, B, C, W::Intake, D>(args);
    // The closure submits the member's task to the runtime alone; a panic drops `future` cleanly
    // with an unfenced `ExitGuard` that sends no end fact.
    match catch_unwind(AssertUnwindSafe(move || R::spawn(future))) {
      Ok(handle) => Ok((reach, Some(handle))),
      Err(payload) => {
        let reason = crate::claim::message(&*payload);
        Err(SpawnError::Panicked {
          error: std::io::Error::other(reason.as_str()),
          payload,
        })
      }
    }
  }
}

pub(crate) struct DriverConfig<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> {
  pub(crate) launch: R::Instant,
  pub(crate) team_options: TeamOptions,
  pub(crate) supervisor: Supervisor,
  pub(crate) initial_actions: Vec<Action>,
  pub(crate) facts_tx: UnboundedSender<Fact>,
  pub(crate) facts_rx: UnboundedReceiver<Fact>,
  pub(crate) way: W,
  pub(crate) quarantine: Arc<Quarantine>,
  pub(crate) record: Arc<Record>,
  pub(crate) late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
  pub(crate) lends: Arc<LateLends<W::Claim>>,
  pub(crate) flusher: Arc<Flusher<D>>,
  pub(crate) services: Arc<ServiceCell>,
  pub(crate) driver_clone: D,
  pub(crate) build: std::sync::Arc<M::Build>,
  pub(crate) observer: std::sync::Arc<dyn Observer>,
  #[cfg(all(feature = "test-util", not(loom)))]
  pub(crate) stepper: Option<std::sync::Arc<crate::stepper::Core>>,
  #[cfg(feature = "replay")]
  pub(crate) tape: Option<Tape>,
  pub(crate) mode: PhantomData<fn() -> M>,
}

pub(crate) type DriverFrame<M, W, R> = FrameGuard<<M as DriverMode<W>>::Error, R>;

/// The supervisor task's one value: its [`FrameGuard`] and its [`Driver`], whose drop ends the team
/// where the runtime drops that task unpolled or mid-run.
pub(crate) struct FramedDriver<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> {
  pub(crate) frame: DriverFrame<M, W, R>,
  pub(crate) driver: Driver<R, M, W, D>,
}

impl<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> Drop for FramedDriver<R, M, W, D> {
  /// Never unwinds. It closes the services, whose handles go as handles on a team's input do;
  /// closes the team's ways, recording `Stopped(Aborting)` where no refusal stands; raises every
  /// member's stop signal; closes every generation's cells, which releases every parked reserve;
  /// abandons the ways; closes the shared cells; answers the launch and the shutdown; and aborts the
  /// tasks that are left. Only then does it let any caller's value go: first the places, whose
  /// resting claims read `Dropped`, and then the rest through [`Guard`]. It sets no fence, and
  /// settles no claim in flight, nor one that is queued in a team's channel.
  fn drop(&mut self) {
    if !self.frame.active {
      return;
    }
    self.frame.active = false;
    // The services' handles go first, where their tokens are owed: each may run its own team's
    // observer's destructor before what follows is woken or answered.
    self.frame.services.close();
    self.driver.services.close();
    let mut caught = Vec::new();
    self.driver.close_way(&mut caught);
    self.frame.raise_stops(&mut caught);
    self.driver.close_places(&mut caught);
    self.driver.abandon(&mut caught);
    self.driver.close_shared_cells(&mut caught);
    for slot in &self.frame.launch_slots {
      if let Some(error) = slot.close_and_take() {
        self.driver.untaken_errors.push(error);
      }
    }
    self.frame.finish_cancelled_into(&mut caught);
    self.driver.drop_collected(caught);
  }
}

/// Maximum consecutive flusher spawns performed inside one driver poll before deferring further
/// replacement attempts to a later wake or sample tick.
const MAX_FLUSHER_REPLACES_PER_POLL: usize = 2;

/// Polls `future`, returning its output alongside whether it returned `Poll::Pending` at least
/// once.
async fn track_yield<F: core::future::Future>(future: F) -> (F::Output, bool) {
  let mut future = pin!(future);
  let mut yielded = false;
  let output = core::future::poll_fn(|cx| match future.as_mut().poll(cx) {
    core::task::Poll::Ready(out) => core::task::Poll::Ready(out),
    core::task::Poll::Pending => {
      yielded = true;
      core::task::Poll::Pending
    }
  })
  .await;
  (output, yielded)
}

/// Yields once to the runtime so cancellation and other tasks can run between retries.
async fn yield_once() {
  let mut yielded = false;
  core::future::poll_fn(|cx| {
    if yielded {
      core::task::Poll::Ready(())
    } else {
      yielded = true;
      // The closure wakes the runtime's own waker; a panic leaves no crate state half written.
      if let Err(payload) = catch_unwind(AssertUnwindSafe(|| cx.waker().wake_by_ref())) {
        dispose(payload);
      }
      core::task::Poll::Pending
    }
  })
  .await;
}

/// A team's supervisor driver task, running on `R`, over the team's ways `W`.
pub(crate) struct Driver<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> {
  launch: R::Instant,
  team_options: TeamOptions,
  supervisor: Supervisor,
  initial_actions: Vec<Action>,
  timers: Timers,
  facts_tx: Held<UnboundedSender<Fact>>,
  facts_rx: Held<UnboundedReceiver<Fact>>,
  /// The team's ways, until the team ends.
  way: Option<W>,
  quarantine: Arc<Quarantine>,
  record: Arc<Record>,
  late: Arc<LateMarks<<W::Claim as Claim>::Origin>>,
  lends: Arc<LateLends<W::Claim>>,
  flusher: Arc<Flusher<D>>,
  services: Arc<ServiceCell>,
  flusher_generation: Option<u64>,
  flusher_ended: bool,
  flusher_flushed: bool,
  flusher_replaces_in_poll: usize,
  flusher_spawn_deferred: bool,
  driver_clone: Option<D>,
  build: Option<std::sync::Arc<M::Build>>,
  observer: Option<std::sync::Arc<dyn Observer>>,
  places: Vec<Option<DriverPlace<W, D>>>,
  totals: Vec<MemberTotals>,
  pending_enlist: VecDeque<Member>,
  owed_fences: VecDeque<Member>,
  immediate_inputs: VecDeque<Input>,
  letting: Letting<W::Claim, D>,
  untaken_errors: Vec<BuildFailure<M::Error>>,
  finished: bool,
  #[cfg(all(feature = "test-util", not(loom)))]
  stepper: Option<std::sync::Arc<crate::stepper::Core>>,
  #[cfg(feature = "replay")]
  tape: Option<Tape>,
  _mode: PhantomData<fn() -> M>,
}

impl<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> Driver<R, M, W, D> {
  /// Closes the team's ways, so that whatever is sent from now on is refused. What a waker
  /// panicked with goes to the lists.
  fn close_way(&mut self, caught: &mut Vec<Caught>) {
    let Some(way) = self.way.as_ref() else {
      return;
    };
    let mut payloads = Vec::new();
    way.close(
      &mut payloads,
      &mut OnDrop {
        record: &self.record,
        lends: &self.lends,
        letting: &mut self.letting,
        caught,
      },
    );
    self.letting.payloads.append(&mut payloads);
  }

  /// Abandons the team's ways: the team goes with no finish.
  fn abandon(&mut self, caught: &mut Vec<Caught>) {
    if let Some(way) = self.way.as_ref() {
      way.abandon(&mut OnDrop {
        record: &self.record,
        lends: &self.lends,
        letting: &mut self.letting,
        caught,
      });
    }
  }

  /// Closes the cells of every generation that is still open, through [`Reach::close_cells`]. The
  /// places stay: one may hold the last of its generation's claims, whose drop settles what rests
  /// there and lets its origins go, and a teardown answers its callers before that.
  fn close_places(&mut self, caught: &mut Vec<Caught>) {
    let Some(way) = self.way.as_ref() else {
      return;
    };
    for place in self.places.iter_mut().flatten() {
      if !place.closed {
        place.reach.close_cells(way, &mut self.letting, caught);
        place.closed = true;
      }
    }
  }

  /// Closes the shared flusher, late-marks, and late-lends cells into `self.letting` without
  /// running caller destructors yet, placing the flusher clone ahead of other clones. The late
  /// lends that are left are settled here: a reply waits for no destructor.
  fn close_shared_cells(&mut self, caught: &mut Vec<Caught>) {
    if let Some(clone) = self.flusher.cell().close() {
      self.letting.clones.insert(0, clone);
    }
    self.letting.leave_marks(self.late.close());
    self.letting.lends.extend(self.lends.close());
    self.letting.settle(&self.record.tally, caught);
  }

  /// Lets the places go, whose last claims are settled where they rest; then destroys all collected
  /// caller values in [`Guard`]'s order (reporting panics to the observer when still present), then
  /// drops what the team's producers share, and the facts' channel, under catches.
  fn drop_collected(&mut self, caught: Vec<Caught>) {
    self.places.clear();
    let last = self.way.take().map(|way| {
      let Ends { channel, last } = way.end();
      self.letting.spend(channel);
      last
    });
    if let Some(clone) = self.driver_clone.take() {
      self.letting.clones.push(clone);
    }
    if let Some(observer) = self.observer.take() {
      for item in caught {
        let call = item.call;
        let payload = item.into_payload();
        let panicked = CallbackPanic::read(call, &*payload);
        self.letting.payloads.push(payload);
        tell_keeping(
          &*observer,
          &Event::CallbackPanicked(panicked),
          &mut self.letting.payloads,
        );
      }
      let guard = Guard::new(
        mem::take(&mut self.letting),
        mem::take(&mut self.untaken_errors),
        self.build.take(),
        observer,
      );
      drop(guard);
    } else {
      for item in caught {
        dispose(item.into_payload());
      }
      drop(mem::take(&mut self.letting));
      self.untaken_errors.drain(..).for_each(discard);
      if let Some(build) = self.build.take() {
        discard(build);
      }
    }
    if let Some(last) = last {
      discard(last);
    }
    if let Some(facts) = self.facts_tx.take() {
      discard(facts);
    }
    if let Some(facts) = self.facts_rx.take() {
      discard(facts);
    }
  }
}

impl<R: RuntimeLite, M: DriverMode<W>, W: Ways, D> Drop for Driver<R, M, W, D> {
  /// Never unwinds: if the supervisor's future is dropped unpolled or cancelled mid-run, every
  /// caller-owned value is let go in `Guard`'s order (downstream clones first, observer last),
  /// each under a catch of its own.
  fn drop(&mut self) {
    if self.finished {
      return;
    }
    // Handles on other teams' inputs, which go first here too.
    self.services.close();
    let mut caught = Vec::new();
    self.close_places(&mut caught);
    self.abandon(&mut caught);
    self.close_shared_cells(&mut caught);
    self.drop_collected(caught);
  }
}

impl<R, M, W, D> Driver<R, M, W, D>
where
  R: RuntimeLite,
  M: DriverMode<W>,
  W: Ways,
  D: Downstream<<W::Claim as Claim>::Origin, M::Output>,
{
  pub(crate) fn new(config: DriverConfig<R, M, W, D>) -> Self {
    #[cfg(feature = "replay")]
    if let Some(tape) = &config.tape {
      tape.launched(Launch::of(config.supervisor.taped()));
    }
    let width = config.supervisor.width();
    let places = (0..width).map(|_| None).collect();
    let totals = (0..width).map(|_| MemberTotals::default()).collect();
    Self {
      launch: config.launch,
      team_options: config.team_options,
      supervisor: config.supervisor,
      initial_actions: config.initial_actions,
      timers: Timers::new(),
      facts_tx: Held::new(config.facts_tx),
      facts_rx: Held::new(config.facts_rx),
      way: Some(config.way),
      quarantine: config.quarantine,
      record: config.record,
      late: config.late,
      lends: config.lends,
      flusher: config.flusher,
      services: config.services,
      flusher_generation: None,
      flusher_ended: true,
      flusher_flushed: false,
      flusher_replaces_in_poll: 0,
      flusher_spawn_deferred: false,
      driver_clone: Some(config.driver_clone),
      build: Some(config.build),
      observer: Some(config.observer),
      places,
      totals,
      pending_enlist: VecDeque::new(),
      owed_fences: VecDeque::new(),
      immediate_inputs: VecDeque::new(),
      letting: Letting::default(),
      untaken_errors: Vec::new(),
      finished: false,
      #[cfg(all(feature = "test-util", not(loom)))]
      stepper: config.stepper,
      #[cfg(feature = "replay")]
      tape: config.tape,
      _mode: config.mode,
    }
  }

  /// Reads the team's monotonic clock (nanoseconds since launch) once.
  fn now(&self) -> Moment {
    let elapsed =
      <R::Instant as agnostic_lite::time::Instant>::now().saturating_duration_since(self.launch);
    Moment::from_nanos(u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX))
  }

  /// Tells `event` to the team's observer, keeping any panic payloads for the guard.
  fn tell_event(&mut self, event: &Event) {
    if let Some(observer) = self.observer.as_ref() {
      tell_keeping(&**observer, event, &mut self.letting.payloads);
    }
  }

  /// Tells each caught panic to the observer, keeping its payload for the guard.
  fn tell_caught(&mut self, caught: Vec<Caught>) {
    for item in caught {
      let call = item.call;
      let payload = item.into_payload();
      let panicked = CallbackPanic::read(call, &*payload);
      self.letting.payloads.push(payload);
      self.tell_event(&Event::CallbackPanicked(panicked));
    }
  }

  /// Hands everything let go so far to a blocking task, ended by `detach()`.
  fn hand_over(&mut self) {
    if self.letting.is_empty() && self.untaken_errors.is_empty() {
      return;
    }
    let Some(observer) = self.observer.as_ref() else {
      return;
    };
    let guard = Guard::new(
      mem::take(&mut self.letting),
      mem::take(&mut self.untaken_errors),
      None::<std::sync::Arc<M::Build>>,
      std::sync::Arc::clone(observer),
    );
    drop_on_the_pool::<R, _>(guard, &**observer);
  }

  /// Tells a panic of one of the runtime's doors, or of a wake that a reply made, as a `Waker`'s,
  /// and keeps its payload for the guard.
  fn tell_runtime(&mut self, payload: Box<dyn Any + Send>) {
    self.tell_caught(vec![Caught::new(CallbackKind::Waker, payload)]);
  }

  /// Sets the runtime's timer to `instant`: the one that stands is reset; and where none does, or
  /// its reset panicked, one is made. Answers whether a timer is set.
  ///
  /// A timer is another party's code: each call of it is made under a catch, and what one panicked
  /// with is told. One that cannot be made is not asked for again and again: its caller decides.
  fn set_timer(&mut self, timer: &mut Pinned<'_, R::Sleep>, instant: R::Instant) -> bool {
    if let Some(standing) = timer.future() {
      // The closure resets the pinned timer alone: one that unwinds is let go below, whole or not.
      let Err(payload) = catch_unwind(AssertUnwindSafe(|| standing.reset(instant))) else {
        return true;
      };
      self.tell_runtime(payload);
      self.let_timer_go(timer);
    }
    // The closure makes a timer, and touches nothing of the crate's.
    match catch_unwind(AssertUnwindSafe(|| R::sleep_until(instant))) {
      Ok(fresh) => {
        timer.fill(fresh);
        true
      }
      Err(payload) => {
        self.tell_runtime(payload);
        false
      }
    }
  }

  /// Lets the runtime's timer go, where one stands, under a catch; what its drop panicked with is
  /// told.
  fn let_timer_go(&mut self, timer: &mut Pinned<'_, R::Sleep>) {
    let mut left = Vec::new();
    timer.let_go_into(&mut left);
    for payload in left.into_iter().filter_map(Held::into_inner) {
      self.tell_runtime(payload);
    }
  }

  /// The runtime sets no timer: nobody is left to time a stall, a rebuild, a deadline or a grace.
  /// The team stops as at an aborting stop that gives no grace, and one that aborts already ends its
  /// grace, whether a timer was armed for it or not. So the team is finished, whatever its phase.
  fn stop_untimed(&mut self, frame: &mut DriverFrame<M, W, R>) {
    let now = self.now();
    let stop = Input::Stop {
      stopping: Stopping::Aborting,
      limit: None,
      grace: None,
    };
    self.feed(now, stop, frame);
    self.feed(now, Input::Fired(Timer::Grace), frame);
  }

  /// Writes the current supervisor state into the record's published snapshot rows, in place: the
  /// rows were allocated once, at the launch.
  fn publish(&self, now: Moment) {
    self.record.publish(|published| {
      published.phase = self.supervisor.phase();
      published.stall_timeout = self.supervisor.stall_timeout();
      published.build_timeout = self.supervisor.build_timeout();
      published.detached = self.supervisor.detached();
      published.members.clear();
      published
        .members
        .extend((0..self.supervisor.width()).map(|at| self.row(at, now)));
    });
  }

  /// The published row of the member at `at`.
  fn row(&self, at: usize, now: Moment) -> PublishedMember {
    let index = MemberIndex::new(u32::try_from(at).unwrap_or(0));
    let totals = &self.totals[at];
    let (cur_turns, cur_items) = self.places[at].as_ref().map_or((0, 0), |place| {
      (place.reach.words().turns(), place.reach.words().items())
    });
    let busy_share = if totals.samples_total == 0 {
      0.0
    } else {
      totals.samples_working as f64 / totals.samples_total as f64
    };
    PublishedMember {
      state: self.supervisor.state(index),
      built: self.supervisor.is_built(index),
      generation: self.supervisor.generation(index),
      turns: totals.prior_turns.saturating_add(cur_turns),
      items: totals.prior_items.saturating_add(cur_items),
      losses: totals.losses,
      consecutive_losses: self.supervisor.consecutive_losses(index),
      in_hand: self.supervisor.in_hand(index),
      activity: self.supervisor.activity(index),
      since: self.supervisor.since(index, now),
      turn_for: self.supervisor.turn_for(index),
      busy_share,
      last_loss: totals.last_loss.clone(),
      woken_for: self.supervisor.woken_for(index, now),
      in_poll_for: self.supervisor.in_poll_for(index, now),
    }
  }

  /// Runs the supervisor driver task to completion, with `frame` held ahead of `driver` in the
  /// future's state.
  pub(crate) async fn run_framed(mut framed: FramedDriver<R, M, W, D>) {
    framed.driver.run(&mut framed.frame).await;
  }

  async fn run(&mut self, frame: &mut DriverFrame<M, W, R>) {
    let initial = mem::take(&mut self.initial_actions);
    self.run_actions(Moment::from_nanos(0), initial, frame);
    self.drain_owed_and_immediate(Moment::from_nanos(0), frame);
    if !self.finished {
      self.publish(Moment::from_nanos(0));
      self.hand_over();
    }

    let timer = pin!(None::<R::Sleep>);
    let mut timer = Pinned::new(timer);
    let mut timer_at: Option<R::Instant> = None;
    // Whether the runtime sets a timer when it is asked: once it does not, facts alone end the team.
    let mut is_timed = true;
    // Whether a poll that panicked ended the last race.
    let mut panicked = false;

    while !self.finished {
      if self.flusher_spawn_deferred && self.timers.deadline(self.launch).is_none() {
        yield_once().await;
        self.flusher_replaces_in_poll = 0;
        self.flusher_spawn_deferred = false;
        self.spawn_flusher(frame);
        if !self.finished {
          self.hand_over();
        }
      }
      let deadline = self.timers.deadline(self.launch).filter(|_| is_timed);
      if let Some(instant) = deadline
        && timer_at != Some(instant)
      {
        is_timed = self.set_timer(&mut timer, instant);
        if !is_timed {
          self.stop_untimed(frame);
          continue;
        }
        timer_at = Some(instant);
      }
      let Some(facts_rx) = self.facts_rx.get_mut() else {
        break;
      };
      let (raced, yielded) = if deadline.is_some()
        && let Some(sleep) = timer.future()
      {
        track_yield(park::race(facts_rx.recv(), sleep)).await
      } else {
        track_yield(park::race(facts_rx.recv(), pending::<R::Instant>())).await
      };
      if yielded {
        self.flusher_replaces_in_poll = 0;
      }

      for left in raced.left {
        if let Some(payload) = left.into_inner() {
          self.tell_runtime(payload);
        }
      }

      let panicked_before = mem::replace(&mut panicked, raced.raced.is_err());
      let now = self.now();
      match raced.raced {
        Ok(Raced::First(Ok(fact))) => {
          self.note_fact(&fact, frame);
          self.feed(now, Input::Fact(fact), frame);
          self.drain_facts(now, frame);
          self.fire_due(now, frame);
        }
        Ok(Raced::First(Err(_))) => {
          self.fire_due(now, frame);
          if !is_timed || self.timers.deadline(self.launch).is_none() {
            break;
          }
        }
        Ok(Raced::Second(_)) => {
          timer_at = None;
          self.drain_facts(now, frame);
          self.fire_due(now, frame);
        }
        Err(payload) => {
          timer_at = None;
          if let Some(payload) = payload.into_inner() {
            self.tell_runtime(payload);
          }
          // The timer may be what panicked: it is not polled again, and the next race has another.
          self.let_timer_go(&mut timer);
          if panicked_before && !yielded {
            // This race had that other one, and ended at its first poll: nothing can be waited for.
            is_timed = false;
            self.stop_untimed(frame);
          } else {
            self.drain_facts(now, frame);
            self.fire_due(now, frame);
          }
        }
      }

      if !self.finished {
        self.hand_over();
      }
    }
  }

  /// Notes flusher end/flush facts and detaches task handles on member end facts before handing
  /// them to the supervisor.
  fn note_fact(&mut self, fact: &Fact, frame: &mut DriverFrame<M, W, R>) {
    match *fact {
      Fact::Flushed(generation) => {
        if self.flusher_generation == Some(generation) {
          self.flusher_ended = true;
          self.flusher_flushed = true;
        }
      }
      Fact::FlusherEnded(generation) => {
        if self.flusher_generation == Some(generation) {
          self.flusher_ended = true;
        }
      }
      Fact::Unbuilt(member, _)
      | Fact::Lost { member, .. }
      | Fact::Crashed(member)
      | Fact::Late(member)
      | Fact::Exited { member, .. } => self.detach_member_handle(member, frame),
      Fact::Built(_) | Fact::Recovered { .. } => {}
    }
  }

  /// Ends `member`'s task handle by `detach()`, if it is still the standing handle for that slot.
  fn detach_member_handle(&mut self, member: Member, frame: &mut DriverFrame<M, W, R>) {
    let at = member.index().get() as usize;
    if let Some(slot) = frame.member_handles.get_mut(at)
      && slot
        .as_ref()
        .is_some_and(|(generation, _)| *generation == member.generation())
      && let Some((_, handle)) = slot.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.detach()))
    {
      self.tell_runtime(payload);
    }
  }

  /// Aborts the task behind `handle`, under a catch. A runtime whose `abort` drops a parked future
  /// at once runs that task's destructors here, on the supervisor's task.
  fn abort(&mut self, handle: TaskHandle<R>) {
    // The closure owns the handle alone; the runtime's own code runs inside.
    if let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.abort())) {
      self.tell_runtime(payload);
    }
  }

  /// Ends `member`'s task by `abort()`, if its handle is still the standing one for that slot.
  fn cancel_member(&mut self, member: Member, frame: &mut DriverFrame<M, W, R>) {
    let at = member.index().get() as usize;
    if let Some(slot) = frame.member_handles.get_mut(at)
      && slot
        .as_ref()
        .is_some_and(|(generation, _)| *generation == member.generation())
      && let Some((_, handle)) = slot.take()
    {
      self.abort(handle);
    }
  }

  /// Drains all facts currently queued in `facts_rx`, oldest first, before any timer.
  fn drain_facts(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    while !self.finished {
      let Some(facts_rx) = self.facts_rx.get_mut() else {
        break;
      };
      match facts_rx.try_recv() {
        Ok(fact) => {
          self.note_fact(&fact, frame);
          self.feed(now, Input::Fact(fact), frame);
        }
        Err(_) => break,
      }
    }
  }

  /// Fires every armed timer whose moment has arrived (`moment <= now`), earliest first.
  fn fire_due(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    while !self.finished {
      let Some((timer, moment)) = self.timers.next_due(now) else {
        break;
      };
      let fired_at = now.max(moment);
      match timer {
        Timer::Sample => self.run_sample(fired_at, frame),
        Timer::Rebuild(_) | Timer::BuildTimeout(_) | Timer::Deadline | Timer::Grace => {
          self.feed(fired_at, Input::Fired(timer), frame);
        }
      }
    }
  }

  /// Runs one complete sample tick at `now`: `Fired(Sample)`, then `Stop`, then each live
  /// `Changed`, then `Sampled`.
  fn run_sample(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    self.feed(now, Input::Fired(Timer::Sample), frame);
    if self.finished {
      return;
    }
    if let Some(raised) = self.record.stop.take() {
      self.feed(
        now,
        Input::Stop {
          stopping: raised.stopping,
          limit: raised.limit,
          grace: raised.grace,
        },
        frame,
      );
      if self.finished {
        return;
      }
    }
    let changes: Vec<Change> = self.record.changes.take().collect();
    for change in changes {
      self.feed(now, Input::Changed(change), frame);
      if self.finished {
        return;
      }
    }
    if self.flusher_spawn_deferred {
      self.flusher_replaces_in_poll = 0;
      self.flusher_spawn_deferred = false;
      self.spawn_flusher(frame);
    }
    let input = self.take_sample();
    self.feed(now, input, frame);
  }

  /// Retries the flusher's first clone if needed, samples every live member, and builds
  /// `Input::Sampled`.
  fn take_sample(&mut self) -> Input {
    let mut caught = Vec::new();
    let filled = self.driver_clone.as_ref().is_some_and(|driver| {
      flusher::first_clone(&self.flusher, &self.record, || driver.clone(), &mut caught)
    });
    if filled {
      self.enlist_pending();
    }
    let downstream_faults = u32::try_from(self.record.faults()).unwrap_or(u32::MAX);
    let width = self.supervisor.width();
    let mut members = Vec::with_capacity(width);
    for at in 0..width {
      let index = MemberIndex::new(u32::try_from(at).unwrap_or(0));
      let generation = self.supervisor.generation(index);
      if !matches!(
        self.supervisor.state(index),
        MemberState::Serving | MemberState::Leaving
      ) {
        continue;
      }
      let Some(place) = self.places[at].as_ref() else {
        continue;
      };
      if place.reach.member().generation() != generation {
        continue;
      }
      let turns = place.reach.words().works();
      let Some(way) = self.way.as_ref() else {
        continue;
      };
      let sampled = place.reach.sample(
        way,
        turns,
        D::clone,
        &self.late,
        &mut OnDriver::<_, _, M::Output>::new(
          self.driver_clone.as_mut(),
          TeamWords {
            flusher: self.flusher.waker(),
            record: &self.record,
            lends: &self.lends,
          },
          &mut self.letting,
          &mut caught,
        ),
      );
      self.totals[at].samples_total = self.totals[at].samples_total.saturating_add(1);
      if sampled.heartbeat.activity == Activity::Working {
        self.totals[at].samples_working = self.totals[at].samples_working.saturating_add(1);
      }
      members.push(sampled);
    }
    self.tell_caught(caught);
    let flusher = if self.flusher_ended {
      None
    } else {
      self.flusher.sampled()
    };
    Input::Sampled {
      members,
      flusher,
      downstream_faults,
    }
  }

  /// The supervisor's answer to `input`; where the team was handed a tape, `input` is written to
  /// it first.
  fn decide(&mut self, now: Moment, input: Input) -> Vec<Action> {
    #[cfg(feature = "replay")]
    if let Some(tape) = &self.tape {
      tape.heard(now, &input);
    }
    self.supervisor.handle(now, input)
  }

  /// Feeds one input to the supervisor, runs all resulting actions, drains any owed `Fenced` and
  /// immediate inputs in order, and publishes the updated snapshot rows.
  fn feed(&mut self, now: Moment, input: Input, frame: &mut DriverFrame<M, W, R>) {
    if self.finished {
      return;
    }
    let actions = self.decide(now, input);
    self.run_actions(now, actions, frame);
    self.drain_owed_and_immediate(now, frame);
    if !self.finished {
      self.publish(now);
    }
  }

  /// Runs every owed `Fenced` first, then any immediate input produced by an action (such as a
  /// failed spawn), before returning to the next fact or timer.
  fn drain_owed_and_immediate(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    while !self.finished {
      if let Some(member) = self.owed_fences.pop_front() {
        let actions = self.decide(now, Input::Fenced(member));
        self.run_actions(now, actions, frame);
        continue;
      }
      if let Some(input) = self.immediate_inputs.pop_front() {
        let actions = self.decide(now, input);
        self.run_actions(now, actions, frame);
        continue;
      }
      break;
    }
  }

  /// Runs each action returned by the supervisor, in order, but for the cancels, which run last:
  /// an `abort` may run a member's destructors at once, and what the other actions settle, tell and
  /// wake does not wait for them. A finish aborts every task that is left itself, once it has
  /// answered.
  fn run_actions(&mut self, now: Moment, actions: Vec<Action>, frame: &mut DriverFrame<M, W, R>) {
    let mut cancels = Vec::new();
    for action in actions {
      if let Action::Cancel(member) = action {
        cancels.push(member);
        continue;
      }
      self.act(now, action, frame);
      if self.finished {
        break;
      }
    }
    for member in cancels {
      self.cancel_member(member, frame);
    }
  }

  fn spawn(&mut self, member: Member, frame: &mut DriverFrame<M, W, R>) {
    let at = member.index().get() as usize;
    if at >= self.places.len() {
      return;
    }
    if let Some(old) = self.places[at].take() {
      self.totals[at].prior_turns = self.totals[at]
        .prior_turns
        .saturating_add(old.reach.words().turns());
      self.totals[at].prior_items = self.totals[at]
        .prior_items
        .saturating_add(old.reach.words().items());
    }

    let (Some(way), Some(build), Some(observer), Some(facts)) = (
      self.way.as_ref(),
      self.build.as_ref().cloned(),
      self.observer.as_ref().cloned(),
      self.facts_tx.get().cloned(),
    ) else {
      if let Some(slot) = frame.stops.get_mut(at) {
        *slot = None;
      }
      return;
    };
    let launch_error = if member.generation().is_first() {
      frame.launch_slots.get(at).cloned()
    } else {
      None
    };

    let spawned = M::spawn::<R, D>(
      member,
      &self.team_options,
      way,
      Arc::clone(&self.services),
      Arc::clone(&self.quarantine),
      self.flusher.waker().clone(),
      Arc::clone(&self.late),
      Arc::clone(&self.lends),
      Arc::clone(&self.record),
      facts,
      observer,
      build,
      launch_error,
      #[cfg(all(feature = "test-util", not(loom)))]
      self.stepper.as_ref(),
    );

    match spawned {
      Ok((reach, handle)) => {
        if let Some(slot) = frame.stops.get_mut(at) {
          *slot = Some(Arc::clone(reach.words()));
        }
        self.places[at] = Some(DriverPlace {
          reach,
          enlisted: false,
          closed: false,
        });
        if let Some(handle) = handle
          && let Some(slot) = frame.member_handles.get_mut(at)
          && let Some((_, previous)) = slot.replace((member.generation(), handle))
        {
          self.abort(previous);
        }
      }
      Err(SpawnError::Io(error)) => {
        if let Some(slot) = frame.stops.get_mut(at) {
          *slot = None;
        }
        self.record_spawn_failure(member, error, frame);
      }
      Err(SpawnError::Panicked { error, payload }) => {
        if let Some(slot) = frame.stops.get_mut(at) {
          *slot = None;
        }
        self.letting.payloads.push(payload);
        self.record_spawn_failure(member, error, frame);
      }
    }
  }

  /// Stores a spawn `io::Error` into the launch slot (for generation 0) and queues the immediate
  /// failure input for the supervisor (`Input::Unspawned` for threads; `Input::Fact(Fact::Crashed)`
  /// for tasks, whose supervisor state machine treats `Unspawned` as thread-only).
  fn record_spawn_failure(
    &mut self,
    member: Member,
    error: std::io::Error,
    frame: &mut DriverFrame<M, W, R>,
  ) {
    let reason = Utf8Bytes::from(error.to_string());
    let at = member.index().get() as usize;
    if member.generation().is_first()
      && let Some(slot) = frame.launch_slots.get(at)
      && let Some(returned) = slot.put(BuildFailure::Thread(error))
    {
      self.untaken_errors.push(returned);
    }
    let input = match M::kind() {
      MemberKind::Thread => Input::Unspawned { member, reason },
      MemberKind::Task => Input::Fact(Fact::Crashed(member)),
    };
    self.immediate_inputs.push_back(input);
  }

  /// Defers enlistment while the flusher's cell holds no clone yet; otherwise enlists `member`.
  fn enlist(&mut self, member: Member) {
    if self.flusher.cell().is_never_filled() {
      if !self.pending_enlist.contains(&member) {
        self.pending_enlist.push_back(member);
      }
      return;
    }
    self.enlist_now(member);
  }

  /// Retries every deferred enlistment once the flusher holds its first clone.
  fn enlist_pending(&mut self) {
    while let Some(member) = self.pending_enlist.pop_front() {
      if self.flusher.cell().is_never_filled() {
        self.pending_enlist.push_front(member);
        break;
      }
      self.enlist_now(member);
    }
  }

  /// Enlists `member` over a clone of the driver's downstream, made under a catch.
  fn enlist_now(&mut self, member: Member) {
    let at = member.index().get() as usize;
    let Some(place) = self.places.get_mut(at).and_then(Option::as_mut) else {
      return;
    };
    if place.reach.member() != member || place.closed || place.enlisted {
      return;
    }
    let (Some(driver), Some(way)) = (self.driver_clone.as_ref(), self.way.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    // The closure clones the caller's downstream alone; no crate state is mutated.
    match catch_unwind(AssertUnwindSafe(|| driver.clone())) {
      Ok(clone) => {
        let enlisted = place.reach.enlist(
          way,
          self.flusher.cell(),
          clone,
          &mut OnDriver::<_, _, M::Output>::new(
            self.driver_clone.as_mut(),
            TeamWords {
              flusher: self.flusher.waker(),
              record: &self.record,
              lends: &self.lends,
            },
            &mut self.letting,
            &mut caught,
          ),
        );
        if matches!(enlisted, Enlisted::Done) {
          place.enlisted = true;
        }
      }
      Err(payload) => {
        caught.push(Caught::new(CallbackKind::Clone, payload));
        place.reach.enlist_failed(way, &self.record, &mut caught);
      }
    }
    self.tell_caught(caught);
  }

  fn reclaim(&mut self, member: Member, outcome: Option<Unanswered<Infallible>>) {
    let at = member.index().get() as usize;
    let Some(place) = self.places.get_mut(at).and_then(Option::as_mut) else {
      return;
    };
    if place.reach.member() != member {
      return;
    }
    let (Some(driver), Some(way)) = (self.driver_clone.as_mut(), self.way.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    let Reclaimed { defect, reassigned } = place.reach.reclaim(
      way,
      outcome,
      &mut OnDriver::<_, _, M::Output>::new(
        Some(driver),
        TeamWords {
          flusher: self.flusher.waker(),
          record: &self.record,
          lends: &self.lends,
        },
        &mut self.letting,
        &mut caught,
      ),
    );
    place.closed = true;
    self.pending_enlist.retain(|&pending| pending != member);
    self.tell_caught(caught);
    if let Some(what) = defect {
      self.tell_event(&Event::Defect(Defect::new(what)));
    }
    self.tell_reassigned(reassigned);
  }

  /// Tells what became of a member's streams, where one was handed off or displaced.
  fn tell_reassigned(&mut self, reassigned: Option<Reassignment>) {
    if let Some(reassigned) = reassigned
      && (reassigned.handed_off() > 0 || reassigned.displaced() > 0)
    {
      self.tell_event(&Event::Reassigned(reassigned));
    }
  }

  /// Passes on what `member`'s waits had parked through [`Reach::pass_on`].
  fn pass_on(&mut self, member: Member, standing: Standing) {
    let at = member.index().get() as usize;
    let Some(place) = self.places.get(at).and_then(Option::as_ref) else {
      return;
    };
    if place.reach.member() != member {
      return;
    }
    let (Some(driver), Some(way)) = (self.driver_clone.as_mut(), self.way.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    let reassigned = place.reach.pass_on(
      way,
      standing,
      D::clone,
      &mut OnDriver::<_, _, M::Output>::new(
        Some(driver),
        TeamWords {
          flusher: self.flusher.waker(),
          record: &self.record,
          lends: &self.lends,
        },
        &mut self.letting,
        &mut caught,
      ),
    );
    self.tell_caught(caught);
    self.tell_reassigned(reassigned);
  }

  /// Raises the flusher's flag, taking a fresh clone first if `last` and the cell was never filled.
  fn flush(&mut self, last: bool) {
    let mut caught = Vec::new();
    if last {
      if let Some(driver) = self.driver_clone.as_ref() {
        flusher::last_flush(&self.flusher, &self.record, || driver.clone(), &mut caught);
      } else {
        self.flusher.flush(true, &mut caught);
      }
    } else {
      self.flusher.flush(false, &mut caught);
    }
    self.tell_caught(caught);
  }

  /// Advances the flusher generation, fills its first clone if needed, aborts any prior flusher
  /// handle, and spawns the new flusher task on `R`.
  fn spawn_flusher(&mut self, frame: &mut DriverFrame<M, W, R>) {
    if self.flusher_replaces_in_poll >= MAX_FLUSHER_REPLACES_PER_POLL {
      self.flusher_spawn_deferred = true;
      return;
    }
    self.flusher_replaces_in_poll += 1;
    self.flusher_spawn_deferred = false;
    let mut caught = Vec::new();
    // The supervisor counts the flusher's generations too. The two counts agree only while at most
    // one spawn is put off: a second road that puts one off needs a generation in the action.
    let generation = self.flusher.advance(&mut caught);
    let filled = self.driver_clone.as_ref().is_some_and(|driver| {
      flusher::first_clone(&self.flusher, &self.record, || driver.clone(), &mut caught)
    });
    self.tell_caught(caught);
    if filled {
      self.enlist_pending();
    }
    let Some(generation) = generation else {
      return;
    };
    self.flusher_generation = Some(generation);
    self.flusher_ended = false;
    self.flusher_flushed = false;
    if let Some(previous) = frame.flusher_handle.take() {
      self.abort(previous);
    }

    let (Some(facts), Some(observer)) = (self.facts_tx.get().cloned(), self.observer.as_ref())
    else {
      return;
    };
    let guard = FlusherGuard::new(facts, generation);
    let words = self.flusher.shared();
    let flusher = Arc::clone(&self.flusher);
    let late = Arc::clone(&self.late);
    let lends = Arc::clone(&self.lends);
    let record = Arc::clone(&self.record);
    let inner_observer = Held::new(std::sync::Arc::clone(observer));
    let outer_observer = Held::new(std::sync::Arc::clone(observer));

    let inner = async move {
      let mut guard = guard;
      let observer = inner_observer;
      let mut lists = RoundLists::<W::Claim>::new();
      let mut caught = Vec::new();
      loop {
        let outcome = flusher::round::<W::Claim, M::Output, D>(
          &flusher,
          generation,
          &late,
          &lends,
          &record,
          &mut lists,
          &mut caught,
        );
        let mut payloads = Vec::new();
        for item in caught.drain(..) {
          let call = item.call;
          let payload = item.into_payload();
          let panicked = CallbackPanic::read(call, &*payload);
          payloads.push(payload);
          if let Some(obs) = observer.get() {
            tell_keeping(&**obs, &Event::CallbackPanicked(panicked), &mut payloads);
          }
        }
        let spent = mem::take(lists.spent());
        let rest = mem::take(lists.rest());
        if !spent.is_empty() || !rest.is_empty() || !payloads.is_empty() {
          if let Some(obs) = observer.get() {
            let drop_guard =
              FlusherDropGuard::new(spent, rest, payloads, std::sync::Arc::clone(obs));
            drop_on_the_pool::<R, _>(drop_guard, &**obs);
          } else {
            spent.into_iter().for_each(discard);
            drop(rest);
            payloads.into_iter().for_each(dispose);
          }
        }
        match outcome {
          Round::Rest => park::rest().await,
          Round::Flushed => {
            guard.flushed();
            break;
          }
          Round::Ended => break,
        }
      }
    };

    let attended = flusher::attended(words, generation, inner);
    let flusher_future = async move {
      let observer = outer_observer;
      if let Err(payload) = attended.await
        && let Some(payload) = payload.into_inner()
      {
        let mut payloads = Vec::new();
        let panicked = CallbackPanic::read(CallbackKind::Waker, &*payload);
        payloads.push(payload);
        if let Some(obs) = observer.get() {
          tell_keeping(&**obs, &Event::CallbackPanicked(panicked), &mut payloads);
          let drop_guard = FlusherDropGuard::<<W::Claim as Claim>::Origin>::new(
            Vec::new(),
            Vec::new(),
            payloads,
            std::sync::Arc::clone(obs),
          );
          drop_on_the_pool::<R, _>(drop_guard, &**obs);
        } else {
          payloads.into_iter().for_each(dispose);
        }
      }
    };
    match catch_unwind(AssertUnwindSafe(move || R::spawn(flusher_future))) {
      Ok(handle) => frame.flusher_handle = Some(handle),
      Err(payload) => {
        self.tell_runtime(payload);
        self.flusher_ended = true;
      }
    }
  }

  /// Runs `act` of the team's ways, over a runner that tells on the driver's own clone; then tells
  /// what a caller's code panicked with.
  fn on_way(&mut self, act: impl FnOnce(&W, &mut OnDriver<'_, W::Claim, D, M::Output>)) {
    let mut caught = Vec::new();
    if let Some(way) = self.way.as_ref() {
      act(
        way,
        &mut OnDriver::new(
          self.driver_clone.as_mut(),
          TeamWords {
            flusher: self.flusher.waker(),
            record: &self.record,
            lends: &self.lends,
          },
          &mut self.letting,
          &mut caught,
        ),
      );
    }
    self.tell_caught(caught);
  }

  /// Nothing more comes in through the team's ways.
  fn close(&mut self) {
    let mut payloads = Vec::new();
    self.on_way(|way, acts| way.close(&mut payloads, acts));
    self.letting.payloads.append(&mut payloads);
  }

  /// Sweeps whatever is still queued: each item is settled with `outcome`, and its `settled` mark is
  /// told on the driver's own clone.
  fn sweep(&mut self, outcome: &Unanswered<Infallible>) {
    self.on_way(|way, acts| {
      way.sweep(outcome, acts);
      wake_caught(acts.team.flusher, acts.caught);
    });
  }

  /// Resolves the launch as staffed after publishing the running snapshot rows, moving any stray
  /// launch errors to the guard.
  fn staff(&mut self, now: Moment, frame: &mut DriverFrame<M, W, R>) {
    for slot in &frame.launch_slots {
      if let Some(error) = slot.close_and_take() {
        self.untaken_errors.push(error);
      }
    }
    self.publish(now);
    if let Some(tx) = frame.launch_tx.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
        let _ = tx.send(Ok(()));
      }))
    {
      self.tell_runtime(payload);
    }
  }

  /// Resolves the launch as refused for `index`, closing the service cell before delivering the
  /// refusal, and keeping its typed failure while handing all other members' untaken launch errors
  /// (and any rejected send's error) to the guard.
  fn unstaff(&mut self, index: MemberIndex, frame: &mut DriverFrame<M, W, R>) {
    // Handles on other teams' inputs: they go before the refusal is delivered, so that whoever
    // reads it finds those teams' ends of input raised.
    self.services.close();
    let at = index.get() as usize;
    let failure = if let Some(limit) = self
      .totals
      .get_mut(at)
      .and_then(|totals| totals.launch_timed_out.take())
    {
      if let Some(slot) = frame.launch_slots.get(at)
        && let Some(error) = slot.close_and_take()
      {
        self.untaken_errors.push(error);
      }
      BuildFailure::TimedOut(limit)
    } else if let Some(error) = frame
      .launch_slots
      .get(at)
      .and_then(|slot| slot.close_and_take())
    {
      error
    } else {
      BuildFailure::Thread(std::io::Error::other("member did not build during launch"))
    };
    for (pos, slot) in frame.launch_slots.iter().enumerate() {
      if pos != at
        && let Some(error) = slot.close_and_take()
      {
        self.untaken_errors.push(error);
      }
    }
    if let Some(tx) = frame.launch_tx.take() {
      let unstaffed = Unstaffed::new(LaunchFailure::Member(MemberFailure::new(index, failure)));
      match catch_unwind(AssertUnwindSafe(move || tx.send(Err(Held::new(unstaffed))))) {
        Ok(Ok(())) | Ok(Err(Ok(()))) => {}
        Ok(Err(Err(returned))) => {
          if let Some(LaunchFailure::Member(member_failure)) =
            returned.into_inner().map(Unstaffed::into_cause)
          {
            self.untaken_errors.push(member_failure.into_cause());
          }
        }
        Err(payload) => {
          self.tell_runtime(payload);
        }
      }
    } else {
      self.untaken_errors.push(failure);
    }
  }

  /// Finishes the team: closes remaining state, releases member and flusher handles, ends the team's
  /// ways, tells `Stopped`, answers `shutdown`, lets the downstream's clones go,
  /// disarms the frame guard, and hands every other caller value (the observer last) to
  /// `R::spawn_blocking`.
  fn finish(&mut self, now: Moment, detached: usize, frame: &mut DriverFrame<M, W, R>) {
    // Handles on other teams' inputs, which go before anything else of this team's, its stop's
    // report included: a chain of teams that waits for its ends of input moves on.
    self.services.close();
    let mut caught = Vec::new();
    self.close_places(&mut caught);

    self.letting.leave_marks(self.late.close());
    // Settled here, with every other claim that the driver settles: a reply waits for no thread of
    // the blocking pool, and for no destructor that a guard runs there.
    self.letting.lends.extend(self.lends.close());
    self.letting.settle(&self.record.tally, &mut caught);
    self.tell_caught(caught);
    if let Some(clone) = self.driver_clone.take() {
      self.letting.clones.push(clone);
    }
    if let Some(clone) = self.flusher.cell().close() {
      self.letting.clones.push(clone);
    }
    for slot in &frame.launch_slots {
      if let Some(error) = slot.close_and_take() {
        self.untaken_errors.push(error);
      }
    }
    if let Some(tx) = frame.launch_tx.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(tx)))
    {
      self.tell_runtime(payload);
    }
    self.pending_enlist.clear();
    self.owed_fences.clear();
    self.immediate_inputs.clear();
    frame.stops.clear();

    let last = self.way.take().map(|way| {
      let Ends { channel, last } = way.end();
      // Each half goes under a catch of its own.
      drop(channel);
      last
    });
    if let Some(facts) = self.facts_tx.take() {
      discard(facts);
    }
    if let Some(facts) = self.facts_rx.take() {
      discard(facts);
    }

    let report = self.record.report(detached);
    self.tell_event(&Event::Stopped(report.clone()));
    self.publish(now);
    if let Some(tx) = frame.shutdown_tx.take()
      && let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
        let _ = tx.send(report);
      }))
    {
      self.tell_runtime(payload);
    }
    // The report is out. The clones of the downstream go first, here, so that the node below sees
    // its producer's end, and whatever they hold of another team's goes back, with no wait for a
    // thread.
    let mut caught = Vec::new();
    for clone in mem::take(&mut self.letting.clones) {
      let_go(clone, CallbackKind::Drop, &mut caught);
    }
    self.tell_caught(caught);
    // A runtime whose `abort` drops a parked future at once runs that task's destructors here.
    for (_, handle) in mem::take(&mut frame.member_handles).into_iter().flatten() {
      self.abort(handle);
    }
    if let Some(handle) = frame.flusher_handle.take() {
      if self.flusher_flushed {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.detach())) {
          self.tell_runtime(payload);
        }
      } else {
        self.abort(handle);
      }
    }
    self.flusher_spawn_deferred = false;
    frame.active = false;
    self.finished = true;

    if let Some(observer) = self.observer.take() {
      let mut guard = Guard::new(
        mem::take(&mut self.letting),
        mem::take(&mut self.untaken_errors),
        self.build.take(),
        observer,
      );
      if let Some(last) = last {
        guard = guard.with_last(last);
      }
      // The guard holds the last of the observer. It is shared with its job, so that a panic of the
      // runtime's here is told through it where that job never took it.
      let guard = Arc::new(Mutex::new(Some(guard)));
      let job = Arc::clone(&guard);
      if let Err(payload) = catch_unwind(AssertUnwindSafe(move || {
        R::spawn_blocking(move || {
          // Taken out first: nothing of a caller's is dropped under the lock.
          let guard = lock(&job).take();
          drop(guard);
        })
        .detach();
      })) {
        let left = lock(&guard).take();
        match left {
          Some(guard) => {
            tell_guard_caught(&guard.observer, Caught::new(CallbackKind::Waker, payload));
          }
          None => dispose(payload),
        }
      }
    }
  }

  fn act(&mut self, now: Moment, action: Action, frame: &mut DriverFrame<M, W, R>) {
    match action {
      Action::Spawn(member) => self.spawn(member, frame),
      Action::Enlist(member) => self.enlist(member),
      Action::Arm(timer, at) => self.timers.arm(timer, at),
      Action::Disarm(timer) => self.timers.disarm(timer),
      Action::Fence { member, from } => {
        let at = member.index().get() as usize;
        if let Some(place) = self.places.get(at).and_then(Option::as_ref)
          && place.reach.member() == member
          && place.reach.fence(from)
        {
          if self.supervisor.phase() == Phase::Launching
            && member.generation().is_first()
            && let Some(totals) = self.totals.get_mut(at)
          {
            let limit = self.supervisor.build_limit(member.index());
            totals.launch_timed_out = Some(limit);
          }
          self.owed_fences.push_back(member);
        }
      }
      Action::Reclaim { member, outcome } => self.reclaim(member, outcome),
      Action::PassOn { member, standing } => self.pass_on(member, standing),
      Action::Flush { last } => self.flush(last),
      Action::SpawnFlusher => self.spawn_flusher(frame),
      Action::Cancel(member) => self.cancel_member(member, frame),
      Action::Signal(member) => {
        let at = member.index().get() as usize;
        if let Some(place) = self.places.get(at).and_then(Option::as_ref)
          && place.reach.member() == member
        {
          let mut caught = Vec::new();
          place.reach.signal(&mut caught);
          self.tell_caught(caught);
        }
      }
      Action::Refuse(outcome) => self.record.refuse(outcome),
      Action::Close => self.close(),
      Action::Sweep(outcome) => self.sweep(&outcome),
      Action::Tell(event) => {
        if let Event::Lost(ref report) = event {
          let at = report.loss().member().index().get() as usize;
          if let Some(totals) = self.totals.get_mut(at) {
            totals.losses = totals.losses.saturating_add(1);
            totals.last_loss = Some(report.loss().clone());
          }
        }
        self.tell_event(&event);
      }
      Action::Staff => self.staff(now, frame),
      Action::Unstaff(index) => self.unstaff(index, frame),
      Action::Finish { detached } => self.finish(now, detached, frame),
    }
  }
}

#[cfg(all(test, not(loom)))]
pub(crate) mod tests;
