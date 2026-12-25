#![allow(dead_code, reason = "driven from step 2")]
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
use fairlane::{Lane, Moment, Policy, Receiver, Sender};
use futures_channel::{
  mpsc::{UnboundedReceiver, UnboundedSender},
  oneshot,
};
use smol_bytes::Utf8Bytes;

#[cfg(feature = "replay")]
use crate::replay::{Launch, Tape};
use crate::{
  Activity, AsyncBuild, AsyncWork, Build, BuildFailure, CallbackKind, CallbackPanic, Claim, Defect,
  Downstream, Effective, Event, Fate, Fingerprint, Generation, LaunchFailure, Limit, Loss,
  LossKind, Member, MemberFailure, MemberIndex, MemberState, Observer, Outcome, Parent, Phase,
  ShutdownReport, Stopping, TeamLane, TeamOptions, Tiered, Unanswered, Unbuilt, Unstaffed, Work,
  cell::{DownstreamCell, LateMarks, Owed, ReceiverCell},
  claim::{Claims, Guarded, LateLends, Unlent, discard, dispose, let_go, wake_caught},
  event::{tell, tell_keeping},
  flusher::{self, Flusher, FlusherCell, FlusherGuard, Round, RoundLists},
  heartbeat::{Heartbeat, Reading, RunWord, Sample, Standing},
  held::{Held, release},
  ledger::{Stage, TurnKind},
  member::{
    Caught, ExitGuard, LaunchSlot, Shares, TaskArgs, ThreadArgs, member_loop, task_loop,
    thread_name,
  },
  park::{self, MemberWaker, Raced},
  pooled::{Band, Banded, Caps, Inlet},
  quarantine::Quarantine,
  requests::{ErasedReply, GenRequestCell, RequestCell, ServiceCell},
  stop::StopSignal,
  supervisor::{Action, Change, Input, MemberKind, Supervisor, Timer},
  sync::{Arc, AtomicBool, AtomicU64, AtomicUsize, Mutex, Ordering, lock},
  team::Finished,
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
}

impl Raised {
  /// `self`, merged with `later`, which was raised after it. An aborting stop stands over a
  /// graceful one, with the aborting stop's grace, whichever came first. Of two graceful stops,
  /// the earlier deadline stands, where none is the latest; of two aborting stops, the shorter
  /// grace, where none is the shortest.
  fn merge(self, later: Self) -> Self {
    match (self.stopping, later.stopping) {
      (Stopping::Graceful, Stopping::Aborting) => later,
      (Stopping::Aborting, Stopping::Graceful) => self,
      (Stopping::Graceful, Stopping::Graceful) => Self {
        stopping: Stopping::Graceful,
        limit: match (self.limit, later.limit) {
          (Some(one), Some(other)) => Some(one.min(other)),
          (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
          (None, None) => None,
        },
      },
      (Stopping::Aborting, Stopping::Aborting) => Self {
        stopping: Stopping::Aborting,
        limit: match (self.limit, later.limit) {
          (Some(one), Some(other)) => Some(one.min(other)),
          (Some(_), None) | (None, Some(_)) | (None, None) => None,
        },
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
/// its stop signal, and its turn and item counts. Its waker, which holds its run word, is the
/// generation's one other allocation of a fixed size: a clone of it may wait in a line or a cell
/// after the generation, and it holds nothing else. The stop signal's list of a body's waits
/// allocates apart, at a body's first wait, and holds those waits' wakers alone.
pub(crate) struct Words {
  heartbeat: Heartbeat,
  stop: StopSignal,
  turns: AtomicU64,
  items: AtomicU64,
}

impl Words {
  /// The words of a generation that `member` wakes: a build's heartbeat, a stop not raised, and
  /// zero turns and items.
  pub(crate) fn new(member: Waker) -> Self {
    Self {
      heartbeat: Heartbeat::new(),
      stop: StopSignal::new(member),
      turns: AtomicU64::new(0),
      items: AtomicU64::new(0),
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
/// its run word; its stop signal; its claims; and its two cells. Each act of the driver's on that
/// generation is one door of it, which the `Sim`'s driver, the models and the team's driver all
/// call: so no order between the driver and a member is written twice.
///
/// No act awaits; none holds a lock of the crate's own while it calls a caller's code; and none
/// drops a caller's value but one: what an act lets go, it puts in the [`Letting`] lists that its
/// caller hands it. The one is a clone of the downstream that rested with a member. It can hold a
/// unit of room that another waits for, so the act that takes it out lets it go itself, under a
/// catch, as its last line: that unit waits for no thread. A clone's drop is bound not to block.
pub(crate) struct Reach<T, L: Lane, Y: Policy<L>, G: Claim, D> {
  member: Member,
  words: Arc<Words>,
  waker: std::sync::Arc<MemberWaker>,
  claims: Arc<Claims<G>>,
  receiver: Arc<ReceiverCell<T, L, Y>>,
  downstream: Arc<DownstreamCell<D, G::Origin>>,
  request: Arc<GenRequestCell>,
}

/// What the driver's acts let go of, each kind in a list of its own, for its caller's guard to
/// drop, each under a catch.
pub(crate) struct Letting<T, L: Lane, Y: Policy<L>, G: Claim, D> {
  /// Clones of the downstream: those that a cell refused, and so never rested with a member; and,
  /// until the finish or the teardown that found them has answered, those that rested, the
  /// flusher's and the driver's own.
  pub(crate) clones: Vec<D>,
  /// Receivers that a cell handed back.
  pub(crate) receivers: Vec<Receiver<T, L, Y>>,
  /// The origins of items whose `settled` mark was told.
  pub(crate) origins: Vec<G::Origin>,
  /// The claims of a generation that never served, which a reclaim with no outcome found.
  pub(crate) claims: Vec<Guarded<G>>,
  /// The claims that a late lend handed to the team, and that no round of the flusher settled
  /// before the team's finish: each is settled with its outcome where it is let go, with no mark.
  pub(crate) lends: Vec<Unlent<G>>,
  /// Parked reply receivers handed back when a generation's request cell closes.
  pub(crate) replies: Vec<ErasedReply>,
  /// What a caller's code panicked with on the driver's path, once its message was read.
  pub(crate) payloads: Vec<Box<dyn core::any::Any + Send>>,
}

impl<T, L: Lane, Y: Policy<L>, G: Claim, D> Letting<T, L, Y, G, D> {
  pub(crate) fn is_empty(&self) -> bool {
    self.clones.is_empty()
      && self.receivers.is_empty()
      && self.origins.is_empty()
      && self.claims.is_empty()
      && self.lends.is_empty()
      && self.replies.is_empty()
      && self.payloads.is_empty()
  }

  /// Settles every claim that the lists hold, each under a catch, before anything of a caller's is
  /// let go: the origin of each goes to the origins. What a `settle` panicked with goes into
  /// `caught`.
  pub(crate) fn settle(&mut self, caught: &mut Vec<Caught>) {
    for claim in self.claims.drain(..) {
      let (origin, _) = claim.settle_for_mark(Outcome::Unanswered(Unanswered::Dropped), caught);
      self.origins.push(origin);
    }
    for unlent in self.lends.drain(..) {
      if let Some(owed) = unlent.settle(caught) {
        self.origins.push(owed.origin);
      }
    }
  }
}

impl<T, L: Lane, Y: Policy<L>, G: Claim, D> Drop for Letting<T, L, Y, G, D> {
  /// Never unwinds: what the lists still hold, where no guard took it first, is let go here, each
  /// under a catch, with nobody to tell. The claims are settled first: one of a generation that
  /// never served reads `Dropped`, and one that a late lend handed to the team reads its own
  /// outcome. Every value of a caller's goes after them.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    self.settle(&mut caught);
    self.clones.drain(..).for_each(discard);
    self.receivers.drain(..).for_each(discard);
    self.origins.drain(..).for_each(discard);
    self.replies.drain(..).for_each(discard);
    self.payloads.drain(..).for_each(dispose);
    for caught in caught {
      dispose(caught.into_payload());
    }
  }
}

impl<T, L: Lane, Y: Policy<L>, G: Claim, D> Default for Letting<T, L, Y, G, D> {
  fn default() -> Self {
    Self {
      clones: Vec::new(),
      receivers: Vec::new(),
      origins: Vec::new(),
      claims: Vec::new(),
      lends: Vec::new(),
      replies: Vec::new(),
      payloads: Vec::new(),
    }
  }
}

/// What an act of the driver's reaches of the whole team: its flusher's waker, and its record.
#[derive(Clone, Copy)]
pub(crate) struct TeamWords<'a> {
  pub(crate) flusher: &'a Waker,
  pub(crate) record: &'a Record,
}

/// What an enlistment answers.
pub(crate) enum Enlisted {
  /// Both cells are filled, the receiver cell first.
  Done,
  /// Not yet: the flusher's cell holds no clone yet. Neither cell changed: the clone and the
  /// receiver went to the lists, for the guard to let go.
  NotYet,
}

impl<T: Send + 'static, L: Lane, Y: Policy<L>, G: Claim, D> Reach<T, L, Y, G, D> {
  /// A generation of `member`'s, which `waker` wakes: its words, its claims and its two cells, all
  /// new, and its cells empty. The words are born with the woken mark set, here and nowhere else:
  /// so a thread's first park returns at once, whoever starts the thread.
  pub(crate) fn new(member: Member, waker: std::sync::Arc<MemberWaker>) -> Self {
    waker.run().wake();
    let words = Arc::new(Words::new(Waker::from(std::sync::Arc::clone(&waker))));
    Self {
      member,
      words,
      waker,
      claims: Arc::new(Claims::new()),
      receiver: Arc::new(ReceiverCell::new()),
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

  pub(crate) const fn receiver(&self) -> &Arc<ReceiverCell<T, L, Y>> {
    &self.receiver
  }

  pub(crate) const fn downstream(&self) -> &Arc<DownstreamCell<D, G::Origin>> {
    &self.downstream
  }

  pub(crate) const fn request(&self) -> &Arc<GenRequestCell> {
    &self.request
  }

  /// The enlistment of `clone` and `receiver`: the receiver cell is filled FIRST, and the
  /// downstream cell LAST, whose fill wakes the member that waits on it; that member then finds
  /// both cells filled. A cell that hands its thing back puts it in the lists.
  ///
  /// No member is enlisted before the flusher's cell holds its first clone: until then the answer
  /// is [`Enlisted::NotYet`], neither cell changes, and the clone and the receiver go to the lists,
  /// for the guard to let go: an answer that its driver drops holds nothing of a caller's. So no
  /// member pushes a late mark while no clone exists to tell it on, and no driver has to remember
  /// to wait.
  pub(crate) fn enlist(
    &self,
    flusher: &FlusherCell<D>,
    clone: D,
    receiver: Receiver<T, L, Y>,
    letting: &mut Letting<T, L, Y, G, D>,
    caught: &mut Vec<Caught>,
  ) -> Enlisted {
    if flusher.is_never_filled() {
      letting.clones.push(clone);
      letting.receivers.push(receiver);
      return Enlisted::NotYet;
    }
    if let Err(receiver) = self.receiver.fill(receiver) {
      letting.receivers.push(receiver);
    }
    if let Err(clone) = self.downstream.fill(clone, caught) {
      letting.clones.push(clone);
    }
    Enlisted::Done
  }

  /// The driver could make no clone for the enlistment, or for a vacated cell's refill: the
  /// team's count of the downstream's panics in `record` moves, once, and both cells are closed
  /// empty, which wakes the member: it ends as at a crash. No claim is closed.
  pub(crate) fn enlist_failed(&self, record: &Record, caught: &mut Vec<Caught>) {
    record.faulted();
    self.receiver.close(caught);
    if let Some(clone) = self.downstream.close(caught).rested {
      let_go(clone, CallbackKind::Drop, caught);
    }
  }

  /// Closes the generation's cells in the reclaim's order, and touches no claim: a finish's, and
  /// the teardown's, for a generation that no reclaim closed. The clone that rested goes to the
  /// lists, since somebody is still to be answered.
  fn close_cells(&self, letting: &mut Letting<T, L, Y, G, D>, caught: &mut Vec<Caught>) {
    if let Some(clone) = self.downstream.close(caught).rested {
      letting.clones.push(clone);
    }
    self.close_request(letting, caught);
    self.receiver.close(caught);
  }

  /// Closes the request cell. A parked reserve is let go there. A parked reply is withdrawn here,
  /// so that its service works no request that nobody waits for; what it holds of a caller's goes
  /// to the lists.
  fn close_request(&self, letting: &mut Letting<T, L, Y, G, D>, caught: &mut Vec<Caught>) {
    if let Some(mut reply) = self.request.close(caught) {
      reply.withdraw(caught);
      letting.replies.push(reply);
    }
  }

  /// A pass: for `Woken`, the receiver cell's parked wait is let go, and a fresh receiver from
  /// `fresh_receiver` rests in its place. For every standing, and only where the downstream cell
  /// reads a door's wait parked, a fresh clone, which `make_clone` makes from the driver's own,
  /// under a catch, takes the old one's place; a fresh one that is refused goes to the lists. Then
  /// the request cell's parked reserve is passed on, and the team's flusher waker is called: always
  /// for `Woken`, and else only where a clone was changed. It wakes no member itself: the cells do.
  /// A clone that panics moves the team's count in its record, and goes into `caught`, as a
  /// `Clone`: that step does nothing more. Last, the old clone is let go here, under a catch: the
  /// unit of room that it may hold goes on in its drop, and waits for no other thread. What that
  /// drop panicked with goes into `caught`, as a `Drop`.
  pub(crate) fn pass_on(
    &self,
    standing: Standing,
    fresh_receiver: impl FnOnce() -> Receiver<T, L, Y>,
    make_clone: impl FnOnce() -> D,
    team: TeamWords<'_>,
    letting: &mut Letting<T, L, Y, G, D>,
    caught: &mut Vec<Caught>,
  ) {
    let woken = standing == Standing::Woken;
    if woken {
      self.receiver.pass_on(fresh_receiver(), caught);
    }
    let mut passed = None;
    if self.downstream.is_parked() {
      // The closure runs the caller's clone alone, and touches nothing of the crate's.
      match catch_unwind(AssertUnwindSafe(make_clone)) {
        Ok(fresh) => match self.downstream.pass_on(fresh, caught) {
          Ok(old) => passed = Some(old),
          Err(fresh) => letting.clones.push(fresh),
        },
        Err(payload) => {
          team.record.faulted();
          caught.push(Caught::new(CallbackKind::Clone, payload));
        }
      }
    }
    self.request.pass_on(caught);
    if woken || passed.is_some() {
      wake_caught(team.flusher, caught);
    }
    if let Some(old) = passed {
      let_go(old, CallbackKind::Drop, caught);
    }
  }

  /// The generation's reclaim, whole. The downstream cell is closed FIRST. Then the claims are
  /// closed with `outcome`: each that comes back is settled so, and its `settled` mark carries that
  /// outcome's fate; and each mark that a member's settle left owed in its place comes back with
  /// them. Where a mark's first place is the one that the close named for an act in flight, the
  /// mark waits in the cell for that act, and every other is told at once, on `driver`, the
  /// driver's own clone. Then the request cell is closed, whose parked reply is withdrawn, and the
  /// receiver cell; then the team's flusher waker is called. Last, the clone that rested in the
  /// downstream cell is let go here, under a catch, as a pass lets its old one go.
  ///
  /// With no outcome, the claims are closed with `Dropped`, which answers no claim of a generation
  /// that never served; a claim that it does answer goes to the lists, and the answer is a
  /// `Defect`'s text, for the caller to tell.
  pub(crate) fn reclaim<O>(
    &self,
    outcome: Option<Unanswered<Infallible>>,
    driver: &mut D,
    team: TeamWords<'_>,
    letting: &mut Letting<T, L, Y, G, D>,
    caught: &mut Vec<Caught>,
  ) -> Option<&'static str>
  where
    D: Downstream<G::Origin, O>,
  {
    let closing = self.downstream.close(caught);
    let mut defect = None;
    // The marks that the close found owed in their places, then those of the claims it settles.
    let mut owed = Vec::new();
    match outcome {
      Some(outcome) => {
        let fate = Fate::of(outcome.kind());
        for claim in self.claims.close(outcome.clone(), &mut owed) {
          let (origin, first) =
            claim.settle_for_mark(Outcome::Unanswered(outcome.clone().cast()), caught);
          owed.push(Owed {
            origin,
            first: first.unwrap_or_default(),
            fate,
          });
        }
      }
      None => {
        let answered = self.claims.close(Unanswered::Dropped, &mut owed);
        if !answered.is_empty() {
          defect = Some(UNSERVED_CLAIMS);
        }
        letting.claims.extend(answered);
      }
    }
    for owed in owed {
      // The mark of the item that the act in flight names waits in the cell for that act.
      let owed = if closing.in_flight == Some(owed.first) {
        match self.downstream.withhold(owed) {
          Ok(()) => continue,
          Err(owed) => owed,
        }
      } else {
        owed
      };
      tell_settled(driver, owed, team.record, letting, caught);
    }
    self.close_request(letting, caught);
    self.receiver.close(caught);
    wake_caught(team.flusher, caught);
    if let Some(clone) = closing.rested {
      let_go(clone, CallbackKind::Drop, caught);
    }
    defect
  }

  /// A sample of the generation: its one reading, [`sample`], with `turns` for its count of turns.
  /// Where the downstream cell read vacated, and the team's `late` marks were drained since its
  /// generation last owed them a mark, the act refills it: `make_clone` makes a fresh clone from
  /// the driver's own, under a catch, once the reading has let the cell's lock go; then the cell's
  /// refill, which takes the lock again, reads the late marks' drains again, clears the word, and
  /// wakes the member that waits. A cell whose generation's late batch still waits undrained is
  /// refilled at a later sample: so no generation adds a second batch while its first waits. A
  /// clone that cannot be made is [`enlist_failed`](Self::enlist_failed), which moves the count
  /// once and closes both cells.
  pub(crate) fn sample(
    &self,
    turns: u64,
    make_clone: impl FnOnce() -> D,
    record: &Record,
    late: &LateMarks<G::Origin>,
    letting: &mut Letting<T, L, Y, G, D>,
    caught: &mut Vec<Caught>,
  ) -> Sample {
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
    if sampled.refill {
      // The closure runs the caller's clone alone, and touches nothing of the crate's.
      match catch_unwind(AssertUnwindSafe(make_clone)) {
        Ok(fresh) => {
          if let Err(fresh) = self.downstream.refill(fresh, late, caught) {
            letting.clones.push(fresh);
          }
        }
        Err(payload) => {
          caught.push(Caught::new(CallbackKind::Clone, payload));
          self.enlist_failed(record, caught);
        }
      }
    }
    sampled.sample
  }

  /// The driver's fence: its swap of the heartbeat, from `from`. Answers whether it won.
  pub(crate) fn fence(&self, from: Reading) -> bool {
    self.words.heartbeat().fence(from)
  }

  /// The driver's signal: the stop is raised, and then the member is woken. What a task's runtime
  /// waker panicked with goes into `caught`, as a `Waker`.
  pub(crate) fn signal(&self, caught: &mut Vec<Caught>) {
    self.words.stop().raise(caught);
  }
}

/// What the `Defect` of a reclaim with no outcome says, where it found claims.
pub(crate) const UNSERVED_CLAIMS: &str =
  "a reclaim with no outcome found claims in the hands of a generation that never served";

/// One claim, settled with `outcome`, and then its `settled` mark told on `clone`, the driver's
/// own, each under a catch: the reclaim's line for each claim, and a sweep's. The mark's fate is
/// read from `outcome` before the settle; the origin goes to the lists.
pub(crate) fn settle_and_mark<T, L: Lane, Y: Policy<L>, G: Claim, D, O>(
  claim: Guarded<G>,
  outcome: Outcome<G::Answer, G::Fault>,
  clone: &mut D,
  record: &Record,
  letting: &mut Letting<T, L, Y, G, D>,
  caught: &mut Vec<Caught>,
) where
  D: Downstream<G::Origin, O>,
{
  let fate = Fate::of(outcome.kind());
  let (origin, first) = claim.settle_for_mark(outcome, caught);
  let owed = Owed {
    origin,
    first: first.unwrap_or_default(),
    fate,
  };
  tell_settled(clone, owed, record, letting, caught);
}

/// Tells `owed`'s `settled` mark on `clone`, under a catch: a mark that panics goes into `caught`,
/// as a `Mark`, and moves the team's count in `record`. Its origin goes to the lists.
fn tell_settled<T, L: Lane, Y: Policy<L>, G: Claim, D, O>(
  clone: &mut D,
  owed: Owed<G::Origin>,
  record: &Record,
  letting: &mut Letting<T, L, Y, G, D>,
  caught: &mut Vec<Caught>,
) where
  D: Downstream<G::Origin, O>,
{
  let Owed {
    origin,
    first,
    fate,
  } = owed;
  // The closure holds the clone, and reads the origin: neither is left half written by an unwind.
  let told = catch_unwind(AssertUnwindSafe(|| {
    clone.settled(Parent::filed(&origin, first), fate);
  }));
  if let Err(payload) = told {
    record.faulted();
    caught.push(Caught::new(CallbackKind::Mark, payload));
  }
  letting.origins.push(origin);
}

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
/// before any other value of a caller's; then receivers, origins, parked replies, swept items,
/// untaken build errors, caught panic payloads, and the build factory — each under a catch of its
/// own, telling the observer any panic — and lets the observer go last.
pub(crate) struct Guard<T, L: Lane, Y: Policy<L>, G: Claim, D, I = (), E = (), B = ()> {
  letting: Letting<T, L, Y, G, D>,
  items: Vec<I>,
  build_errors: Vec<BuildFailure<E>>,
  build: Option<std::sync::Arc<B>>,
  finish_inlet: Option<Box<dyn Any + Send>>,
  observer: Held<std::sync::Arc<dyn Observer>>,
}

impl<T, L: Lane, Y: Policy<L>, G: Claim, D, I, E, B> Guard<T, L, Y, G, D, I, E, B> {
  /// Builds a guard over everything one driver step or finish let go of.
  pub(crate) fn new(
    letting: Letting<T, L, Y, G, D>,
    items: Vec<I>,
    build_errors: Vec<BuildFailure<E>>,
    build: Option<std::sync::Arc<B>>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self {
      letting,
      items,
      build_errors,
      build,
      finish_inlet: None,
      observer: Held::new(observer),
    }
  }

  /// Attaches the driver's inlet handle to be dropped on the blocking thread at finish.
  pub(crate) fn with_finish_inlet(mut self, inlet: Box<dyn Any + Send>) -> Self {
    self.finish_inlet = Some(inlet);
    self
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.letting.is_empty()
      && self.items.is_empty()
      && self.build_errors.is_empty()
      && self.build.is_none()
      && self.finish_inlet.is_none()
  }
}

impl<T, L: Lane, Y: Policy<L>, G: Claim, D> Guard<T, L, Y, G, D> {
  /// Builds a guard over `letting` alone, with no swept items, build errors, or build factory.
  pub(crate) fn from_letting(
    letting: Letting<T, L, Y, G, D>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self::new(letting, Vec::new(), Vec::new(), None, observer)
  }
}

impl<T, L: Lane, Y: Policy<L>, G: Claim, D, I, E, B> Drop for Guard<T, L, Y, G, D, I, E, B> {
  /// Never unwinds: every claim left is settled; then every downstream clone goes, before any other
  /// value of a caller's; then the rest, each under a catch of its own; the observer goes last.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    self.letting.settle(&mut caught);
    for item in caught {
      tell_guard_caught(&self.observer, item);
    }
    for clone in self.letting.clones.drain(..) {
      drop_telling(clone, &self.observer);
    }
    for receiver in self.letting.receivers.drain(..) {
      drop_telling(receiver, &self.observer);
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
    for item in self.items.drain(..) {
      drop_telling(item, &self.observer);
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
    if let Some(inlet) = self.finish_inlet.take() {
      drop_telling(inlet, &self.observer);
    }
    if let Some(observer) = self.observer.take() {
      discard(observer);
    }
  }
}

/// What the flusher's task hands to `R::spawn_blocking` so spent origins and caught panic payloads
/// are dropped off the runtime's async workers.
pub(crate) struct FlusherDropGuard<Origin> {
  origins: Vec<Origin>,
  payloads: Vec<Box<dyn Any + Send>>,
  observer: Held<std::sync::Arc<dyn Observer>>,
}

impl<Origin> FlusherDropGuard<Origin> {
  /// Builds a guard over spent `origins` and caught `payloads`.
  pub(crate) fn new(
    origins: Vec<Origin>,
    payloads: Vec<Box<dyn Any + Send>>,
    observer: std::sync::Arc<dyn Observer>,
  ) -> Self {
    Self {
      origins,
      payloads,
      observer: Held::new(observer),
    }
  }

  pub(crate) fn is_empty(&self) -> bool {
    self.origins.is_empty() && self.payloads.is_empty()
  }
}

impl<Origin> Drop for FlusherDropGuard<Origin> {
  fn drop(&mut self) {
    for origin in self.origins.drain(..) {
      drop_telling(origin, &self.observer);
    }
    for payload in self.payloads.drain(..) {
      drop_telling(payload, &self.observer);
    }
    if let Some(observer) = self.observer.take() {
      discard(observer);
    }
  }
}

type PoolReach<I, G, L, Y, D> = Reach<Banded<I, G, L>, Band<L>, Y, G, D>;
type PoolLetting<I, G, L, Y, D> = Letting<Banded<I, G, L>, Band<L>, Y, G, D>;
type PoolSender<I, G, L, Y> = Sender<Banded<I, G, L>, Band<L>, Y>;
type PoolReceiver<I, G, L, Y> = Receiver<Banded<I, G, L>, Band<L>, Y>;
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
type Spawned<I, G, L, Y, D, R> =
  Result<(PoolReach<I, G, L, Y, D>, Option<TaskHandle<R>>), SpawnError>;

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
pub(crate) struct FrameGuard<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>, E, R: RuntimeLite> {
  pub(crate) active: bool,
  pub(crate) services: Arc<ServiceCell>,
  pub(crate) inlet: Option<Arc<Inlet<I, G, L, Y>>>,
  pub(crate) record: Arc<Record>,
  pub(crate) finished: Arc<Finished>,
  pub(crate) stops: Vec<Option<Arc<Words>>>,
  pub(crate) member_handles: Vec<Option<(Generation, TaskHandle<R>)>>,
  pub(crate) flusher_handle: Option<TaskHandle<R>>,
  pub(crate) shutdown_tx: Option<oneshot::Sender<ShutdownReport>>,
  pub(crate) launch_tx: Option<oneshot::Sender<LaunchReply<E>>>,
  pub(crate) launch_slots: Vec<Arc<LaunchSlot<E>>>,
}

impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>, E, R: RuntimeLite> FrameGuard<I, G, L, Y, E, R> {
  /// Closes the team's inlet so future sends are refused, deferring both caught wake/observer
  /// panic payloads and the inlet handle itself until after every generation has closed.
  fn close_inlet_into(
    &mut self,
    payloads: &mut Vec<Box<dyn Any + Send>>,
  ) -> Option<Arc<Inlet<I, G, L, Y>>> {
    let inlet = self.inlet.take()?;
    inlet.close(payloads);
    Some(inlet)
  }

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
      let report = ShutdownReport::new(self.finished.read(), detached);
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
struct DriverPlace<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>, D> {
  reach: PoolReach<I, G, L, Y, D>,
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

/// How [`Driver`] builds and starts one generation of a member: OS threads ([`ThreadMode`]) or
/// runtime tasks ([`TaskMode`]).
// On the trait: clippy 1.101 reads no `allow` on `spawn` itself where its parameter behind a `cfg`
// is in the build.
#[allow(
  clippy::too_many_arguments,
  reason = "`spawn` is one handoff, which bundles the generation's shares"
)]
pub(crate) trait DriverMode {
  type Build: Send + Sync + 'static;
  type Item: Send + 'static;
  type Output;
  type Answer;
  type Fault: fmt::Display;
  type Error: fmt::Display + Send + 'static;

  fn kind() -> MemberKind;

  fn fingerprint(item: &Self::Item) -> Option<Fingerprint>;

  /// Starts one generation of `member`, returning its [`Reach`] and, for tasks, its join handle.
  fn spawn<R, G, D, L, Y>(
    member: Member,
    options: &TeamOptions,
    tx: PoolSender<Self::Item, G, L, Y>,
    caps: Arc<Caps<L>>,
    services: Arc<ServiceCell>,
    quarantine: Arc<Quarantine>,
    flusher: Waker,
    late: Arc<LateMarks<G::Origin>>,
    lends: Arc<LateLends<G>>,
    record: Arc<Record>,
    facts: UnboundedSender<Fact>,
    observer: std::sync::Arc<dyn Observer>,
    build: std::sync::Arc<Self::Build>,
    launch_error: Option<Arc<LaunchSlot<Self::Error>>>,
    #[cfg(all(feature = "test-util", not(loom)))] stepper: Option<
      &std::sync::Arc<crate::stepper::Core>,
    >,
  ) -> Spawned<Self::Item, G, L, Y, D, R>
  where
    R: RuntimeLite,
    G: Claim<Answer = Self::Answer, Fault = Self::Fault>,
    D: Downstream<G::Origin, Self::Output>,
    L: TeamLane,
    Y: Policy<Band<L>>;
}

/// [`DriverMode`] for a pooled team of resident OS threads.
pub(crate) struct ThreadMode<B>(PhantomData<fn() -> B>);

impl<B> DriverMode for ThreadMode<B>
where
  B: Build,
  B::State: Work<Stream = ()>,
  <B::State as Work>::Item: Send + 'static,
  <B::State as Work>::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
{
  type Build = B;
  type Item = <B::State as Work>::Item;
  type Output = <B::State as Work>::Output;
  type Answer = <B::State as Work>::Answer;
  type Fault = <B::State as Work>::Fault;
  type Error = B::Error;

  fn kind() -> MemberKind {
    MemberKind::Thread
  }

  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    <B::State as Work>::fingerprint(item)
  }

  fn spawn<R, G, D, L, Y>(
    member: Member,
    options: &TeamOptions,
    tx: PoolSender<Self::Item, G, L, Y>,
    caps: Arc<Caps<L>>,
    services: Arc<ServiceCell>,
    quarantine: Arc<Quarantine>,
    flusher: Waker,
    late: Arc<LateMarks<G::Origin>>,
    lends: Arc<LateLends<G>>,
    record: Arc<Record>,
    facts: UnboundedSender<Fact>,
    observer: std::sync::Arc<dyn Observer>,
    build: std::sync::Arc<Self::Build>,
    launch_error: Option<Arc<LaunchSlot<Self::Error>>>,
    #[cfg(all(feature = "test-util", not(loom)))] stepper: Option<
      &std::sync::Arc<crate::stepper::Core>,
    >,
  ) -> Spawned<Self::Item, G, L, Y, D, R>
  where
    R: RuntimeLite,
    G: Claim<Answer = Self::Answer, Fault = Self::Fault>,
    D: Downstream<G::Origin, Self::Output>,
    L: TeamLane,
    Y: Policy<Band<L>>,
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

    let reach = Reach::new(member, std::sync::Arc::clone(&member_waker));
    let end_facts = facts.clone();
    let shares = Shares {
      claims: Arc::clone(reach.claims()),
      downstream: Arc::clone(reach.downstream()),
      request: Arc::clone(reach.request()),
      services,
      quarantine,
      suspects: Box::new(tx),
      flusher,
      late,
      lends,
      record,
      fingerprint: Self::fingerprint,
    };
    let args = ThreadArgs {
      member,
      label: options.label().clone(),
      words: Arc::clone(reach.words()),
      member_waker: std::sync::Arc::clone(&member_waker),
      receiver: Arc::clone(reach.receiver()),
      caps,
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
    match builder.spawn(move || member_loop(args)) {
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

/// [`DriverMode`] for a pooled team of runtime tasks.
pub(crate) struct TaskMode<B>(PhantomData<fn() -> B>);

impl<B> DriverMode for TaskMode<B>
where
  B: AsyncBuild,
  B::State: AsyncWork<Stream = ()>,
  <B::State as AsyncWork>::Item: Send + Sync + 'static,
  <B::State as AsyncWork>::Fault: fmt::Display + Send + Sync,
  B::Error: fmt::Display + Send + 'static,
{
  type Build = B;
  type Item = <B::State as AsyncWork>::Item;
  type Output = <B::State as AsyncWork>::Output;
  type Answer = <B::State as AsyncWork>::Answer;
  type Fault = <B::State as AsyncWork>::Fault;
  type Error = B::Error;

  fn kind() -> MemberKind {
    MemberKind::Task
  }

  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    <B::State as AsyncWork>::fingerprint(item)
  }

  fn spawn<R, G, D, L, Y>(
    member: Member,
    options: &TeamOptions,
    tx: PoolSender<Self::Item, G, L, Y>,
    caps: Arc<Caps<L>>,
    services: Arc<ServiceCell>,
    quarantine: Arc<Quarantine>,
    flusher: Waker,
    late: Arc<LateMarks<G::Origin>>,
    lends: Arc<LateLends<G>>,
    record: Arc<Record>,
    facts: UnboundedSender<Fact>,
    observer: std::sync::Arc<dyn Observer>,
    build: std::sync::Arc<Self::Build>,
    launch_error: Option<Arc<LaunchSlot<Self::Error>>>,
    #[cfg(all(feature = "test-util", not(loom)))] stepper: Option<
      &std::sync::Arc<crate::stepper::Core>,
    >,
  ) -> Spawned<Self::Item, G, L, Y, D, R>
  where
    R: RuntimeLite,
    G: Claim<Answer = Self::Answer, Fault = Self::Fault>,
    D: Downstream<G::Origin, Self::Output>,
    L: TeamLane,
    Y: Policy<Band<L>>,
  {
    #[cfg(all(feature = "test-util", not(loom)))]
    let _ = stepper;

    let member_waker = MemberWaker::task();
    let reach = Reach::new(member, std::sync::Arc::clone(&member_waker));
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
      suspects: Box::new(tx),
      flusher,
      late,
      lends,
      record,
      fingerprint: Self::fingerprint,
    };
    let args = TaskArgs {
      member,
      label: options.label().clone(),
      words: Arc::clone(reach.words()),
      member_waker,
      receiver: Arc::clone(reach.receiver()),
      caps,
      shares,
      facts,
      exit_guard,
      observer,
      build,
      launch_error,
    };
    let future = task_loop::<R, B, G, D, L, Y>(args);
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

pub(crate) struct DriverConfig<
  R: RuntimeLite,
  M: DriverMode,
  G: Claim,
  D,
  L: TeamLane,
  Y: Policy<Band<L>>,
> {
  pub(crate) launch: R::Instant,
  pub(crate) team_options: TeamOptions,
  pub(crate) supervisor: Supervisor,
  pub(crate) initial_actions: Vec<Action>,
  pub(crate) facts_tx: UnboundedSender<Fact>,
  pub(crate) facts_rx: UnboundedReceiver<Fact>,
  pub(crate) tx: PoolSender<M::Item, G, L, Y>,
  pub(crate) rx: PoolReceiver<M::Item, G, L, Y>,
  pub(crate) caps: Arc<Caps<L>>,
  pub(crate) quarantine: Arc<Quarantine>,
  pub(crate) record: Arc<Record>,
  pub(crate) late: Arc<LateMarks<G::Origin>>,
  pub(crate) lends: Arc<LateLends<G>>,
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

type DriverPlaces<M, G, L, Y, D> = Vec<Option<DriverPlace<<M as DriverMode>::Item, G, L, Y, D>>>;

pub(crate) type DriverFrame<M, G, L, Y, R> =
  FrameGuard<<M as DriverMode>::Item, G, L, Y, <M as DriverMode>::Error, R>;

type ClosedInlet<M, G, L, Y> = Option<Arc<Inlet<<M as DriverMode>::Item, G, L, Y>>>;

/// The supervisor task's one value: its [`FrameGuard`] and its [`Driver`], whose drop ends the team
/// where the runtime drops that task unpolled or mid-run.
pub(crate) struct FramedDriver<
  R: RuntimeLite,
  M: DriverMode,
  G: Claim,
  D,
  L: TeamLane,
  Y: Policy<Band<L>>,
> {
  pub(crate) frame: DriverFrame<M, G, L, Y, R>,
  pub(crate) driver: Driver<R, M, G, D, L, Y>,
}

impl<R: RuntimeLite, M: DriverMode, G: Claim, D, L: TeamLane, Y: Policy<Band<L>>> Drop
  for FramedDriver<R, M, G, D, L, Y>
{
  /// Never unwinds. It closes the services, whose handles go as handles on a team's input do;
  /// closes the inlet, recording `Stopped(Aborting)` where no refusal stands; raises every member's
  /// stop signal; closes every generation's cells, which releases every parked reserve, and the
  /// shared ones; answers the launch and the shutdown; and aborts the tasks that are left. Only
  /// then does it let any caller's value go: first the places, whose resting claims read `Dropped`,
  /// and then the rest through [`Guard`]. It sets no fence, and settles no claim in flight or
  /// queued.
  fn drop(&mut self) {
    if !self.frame.active {
      return;
    }
    self.frame.active = false;
    // The services' handles go first, where their tokens are owed: each may run its own team's
    // observer's destructor before what follows is woken or answered.
    self.frame.services.close();
    self.driver.services.close();
    let closed_inlet = self
      .frame
      .close_inlet_into(&mut self.driver.letting.payloads);
    let mut caught = Vec::new();
    self.frame.raise_stops(&mut caught);
    self.driver.close_places(&mut caught);
    self.driver.close_shared_cells(&mut caught);
    for slot in &self.frame.launch_slots {
      if let Some(error) = slot.close_and_take() {
        self.driver.untaken_errors.push(error);
      }
    }
    self.frame.finish_cancelled_into(&mut caught);
    self.driver.drop_collected(caught, closed_inlet);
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

/// The pooled team's supervisor driver task, running on `R`.
pub(crate) struct Driver<
  R: RuntimeLite,
  M: DriverMode,
  G: Claim,
  D,
  L: TeamLane,
  Y: Policy<Band<L>>,
> {
  launch: R::Instant,
  team_options: TeamOptions,
  supervisor: Supervisor,
  initial_actions: Vec<Action>,
  timers: Timers,
  facts_tx: Held<UnboundedSender<Fact>>,
  facts_rx: Held<UnboundedReceiver<Fact>>,
  tx: Option<PoolSender<M::Item, G, L, Y>>,
  rx: Option<PoolReceiver<M::Item, G, L, Y>>,
  caps: Arc<Caps<L>>,
  quarantine: Arc<Quarantine>,
  record: Arc<Record>,
  late: Arc<LateMarks<G::Origin>>,
  lends: Arc<LateLends<G>>,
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
  places: DriverPlaces<M, G, L, Y, D>,
  totals: Vec<MemberTotals>,
  pending_enlist: VecDeque<Member>,
  owed_fences: VecDeque<Member>,
  immediate_inputs: VecDeque<Input>,
  letting: PoolLetting<M::Item, G, L, Y, D>,
  swept_items: Vec<M::Item>,
  untaken_errors: Vec<BuildFailure<M::Error>>,
  sweep_batch: crate::pooled::Batch<M::Item, G, L>,
  finished: bool,
  #[cfg(all(feature = "test-util", not(loom)))]
  stepper: Option<std::sync::Arc<crate::stepper::Core>>,
  #[cfg(feature = "replay")]
  tape: Option<Tape>,
  _mode: PhantomData<fn() -> M>,
}

impl<R: RuntimeLite, M: DriverMode, G: Claim, D, L: TeamLane, Y: Policy<Band<L>>>
  Driver<R, M, G, D, L, Y>
{
  /// Closes the cells of every generation that is still open, through [`Reach::close_cells`]. The
  /// places stay: one may hold the last of its generation's claims, whose drop settles what rests
  /// there and lets its origins go, and a teardown answers its callers before that.
  fn close_places(&mut self, caught: &mut Vec<Caught>) {
    for place in self.places.iter_mut().flatten() {
      if !place.closed {
        place.reach.close_cells(&mut self.letting, caught);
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
    let left_marks = self.late.close();
    self
      .letting
      .origins
      .extend(left_marks.into_iter().map(|owed| owed.origin));
    self.letting.lends.extend(self.lends.close());
    self.letting.settle(caught);
  }

  /// Lets the places go, whose last claims are settled where they rest; then destroys all collected
  /// caller values in [`Guard`]'s order (reporting panics to the observer when still present), then
  /// drops the deferred inlet handle and remaining internal channel ends under catches.
  fn drop_collected(&mut self, caught: Vec<Caught>, closed_inlet: ClosedInlet<M, G, L, Y>) {
    self.places.clear();
    if let Some(clone) = self.driver_clone.take() {
      self.letting.clones.push(clone);
    }
    if let Some(rx) = self.rx.take() {
      self.letting.receivers.push(rx);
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
        mem::take(&mut self.swept_items),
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
      self.swept_items.drain(..).for_each(discard);
      self.untaken_errors.drain(..).for_each(discard);
      if let Some(build) = self.build.take() {
        discard(build);
      }
    }
    if let Some(inlet) = closed_inlet {
      discard(inlet);
    }
    if let Some(tx) = self.tx.take() {
      discard(tx);
    }
    self.sweep_batch.drain(..).for_each(discard);
    if let Some(facts) = self.facts_tx.take() {
      discard(facts);
    }
    if let Some(facts) = self.facts_rx.take() {
      discard(facts);
    }
  }
}

impl<R: RuntimeLite, M: DriverMode, G: Claim, D, L: TeamLane, Y: Policy<Band<L>>> Drop
  for Driver<R, M, G, D, L, Y>
{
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
    self.close_shared_cells(&mut caught);
    self.drop_collected(caught, None);
  }
}

impl<R, M, G, D, L, Y> Driver<R, M, G, D, L, Y>
where
  R: RuntimeLite,
  M: DriverMode,
  G: Claim<Answer = M::Answer, Fault = M::Fault>,
  D: Downstream<G::Origin, M::Output>,
  L: TeamLane,
  Y: Policy<Band<L>>,
{
  pub(crate) fn new(config: DriverConfig<R, M, G, D, L, Y>) -> Self {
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
      tx: Some(config.tx),
      rx: Some(config.rx),
      caps: config.caps,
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
      swept_items: Vec::new(),
      untaken_errors: Vec::new(),
      sweep_batch: Vec::new(),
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
    if self.letting.is_empty() && self.swept_items.is_empty() && self.untaken_errors.is_empty() {
      return;
    }
    let Some(observer) = self.observer.as_ref() else {
      return;
    };
    let guard = Guard::new(
      mem::take(&mut self.letting),
      mem::take(&mut self.swept_items),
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
  pub(crate) async fn run_framed(mut framed: FramedDriver<R, M, G, D, L, Y>) {
    framed.driver.run(&mut framed.frame).await;
  }

  async fn run(&mut self, frame: &mut DriverFrame<M, G, L, Y, R>) {
    let initial = mem::take(&mut self.initial_actions);
    self.run_actions(Moment::from_nanos(0), initial, frame);
    self.drain_owed_and_immediate(Moment::from_nanos(0), frame);
    if !self.finished {
      self.publish(Moment::from_nanos(0));
      self.hand_over();
    }

    let mut sleep = pin!(R::sleep_until(self.launch));
    let mut sleep_at: Option<R::Instant> = None;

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
      let deadline = self.timers.deadline(self.launch);
      let Some(facts_rx) = self.facts_rx.get_mut() else {
        break;
      };
      let (raced, yielded) = if let Some(instant) = deadline {
        if sleep_at != Some(instant) {
          sleep.as_mut().reset(instant);
          sleep_at = Some(instant);
        }
        track_yield(park::race(facts_rx.recv(), sleep.as_mut())).await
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
          if self.timers.deadline(self.launch).is_none() {
            break;
          }
        }
        Ok(Raced::Second(_)) => {
          sleep_at = None;
          self.drain_facts(now, frame);
          self.fire_due(now, frame);
        }
        Err(payload) => {
          sleep_at = None;
          if let Some(payload) = payload.into_inner() {
            self.tell_runtime(payload);
          }
          self.drain_facts(now, frame);
          self.fire_due(now, frame);
        }
      }

      if !self.finished {
        self.hand_over();
      }
    }
  }

  /// Notes flusher end/flush facts and detaches task handles on member end facts before handing
  /// them to the supervisor.
  fn note_fact(&mut self, fact: &Fact, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
  fn detach_member_handle(&mut self, member: Member, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
  fn cancel_member(&mut self, member: Member, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
  fn drain_facts(&mut self, now: Moment, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
  fn fire_due(&mut self, now: Moment, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
  fn run_sample(&mut self, now: Moment, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
      let turns = place.reach.words().turns();
      let sampled = if let Some(driver) = self.driver_clone.as_ref() {
        place.reach.sample(
          turns,
          || driver.clone(),
          &self.record,
          &self.late,
          &mut self.letting,
          &mut caught,
        )
      } else {
        sample(
          place.reach.member(),
          place.reach.heartbeat(),
          place.reach.waker().run(),
          place.reach.downstream(),
          place.reach.request(),
          &self.late,
          place.reach.claims(),
          turns,
        )
        .sample
      };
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
  fn feed(&mut self, now: Moment, input: Input, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
  fn drain_owed_and_immediate(&mut self, now: Moment, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
  fn run_actions(
    &mut self,
    now: Moment,
    actions: Vec<Action>,
    frame: &mut DriverFrame<M, G, L, Y, R>,
  ) {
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

  fn spawn(&mut self, member: Member, frame: &mut DriverFrame<M, G, L, Y, R>) {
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

    let (Some(tx), Some(build), Some(observer), Some(facts)) = (
      self.tx.as_ref().cloned(),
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

    let spawned = M::spawn::<R, G, D, L, Y>(
      member,
      &self.team_options,
      tx,
      Arc::clone(&self.caps),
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
    frame: &mut DriverFrame<M, G, L, Y, R>,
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
    let (Some(driver), Some(rx)) = (self.driver_clone.as_ref(), self.rx.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    // The closure clones the caller's downstream alone; no crate state is mutated.
    match catch_unwind(AssertUnwindSafe(|| driver.clone())) {
      Ok(clone) => {
        let enlisted = place.reach.enlist(
          self.flusher.cell(),
          clone,
          rx.clone(),
          &mut self.letting,
          &mut caught,
        );
        if matches!(enlisted, Enlisted::Done) {
          place.enlisted = true;
        }
      }
      Err(payload) => {
        caught.push(Caught::new(CallbackKind::Clone, payload));
        place.reach.enlist_failed(&self.record, &mut caught);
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
    let Some(driver) = self.driver_clone.as_mut() else {
      return;
    };
    let mut caught = Vec::new();
    let team = TeamWords {
      flusher: self.flusher.waker(),
      record: &self.record,
    };
    let defect =
      place
        .reach
        .reclaim::<M::Output>(outcome, driver, team, &mut self.letting, &mut caught);
    place.closed = true;
    self.pending_enlist.retain(|&pending| pending != member);
    self.tell_caught(caught);
    if let Some(what) = defect {
      self.tell_event(&Event::Defect(Defect::new(what)));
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
    let (Some(driver), Some(rx)) = (self.driver_clone.as_ref(), self.rx.as_ref()) else {
      return;
    };
    let mut caught = Vec::new();
    let team = TeamWords {
      flusher: self.flusher.waker(),
      record: &self.record,
    };
    place.reach.pass_on(
      standing,
      || rx.clone(),
      || driver.clone(),
      team,
      &mut self.letting,
      &mut caught,
    );
    self.tell_caught(caught);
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
  fn spawn_flusher(&mut self, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
      let mut lists = RoundLists::<G>::new();
      let mut caught = Vec::new();
      loop {
        let outcome = flusher::round::<G, M::Output, D>(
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
        if !spent.is_empty() || !payloads.is_empty() {
          if let Some(obs) = observer.get() {
            let drop_guard = FlusherDropGuard::new(spent, payloads, std::sync::Arc::clone(obs));
            drop_on_the_pool::<R, _>(drop_guard, &**obs);
          } else {
            spent.into_iter().for_each(discard);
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
          let drop_guard =
            FlusherDropGuard::<G::Origin>::new(Vec::new(), payloads, std::sync::Arc::clone(obs));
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

  /// Sweeps every item still queued in the team's channel, settling each with `outcome` and
  /// telling its `settled` mark on the driver's downstream clone.
  fn sweep(&mut self, outcome: &Unanswered<Infallible>) {
    let mut caught = Vec::new();
    if let Some(rx) = self.rx.as_ref() {
      crate::cell::sweep(rx, &mut self.sweep_batch, &mut caught);
    }
    if let Some(driver) = self.driver_clone.as_mut() {
      for received in self.sweep_batch.drain(..) {
        let ordinal = received.ordinal();
        let (envelope, lane) = match received.into_item() {
          Banded::Work(lane, envelope) => (envelope, Some(lane)),
          Banded::Suspect(envelope) => (envelope, None),
          Banded::Wake => continue,
        };
        let (item, mut claim, origin) = envelope.open();
        if let Some(lane) = lane {
          claim.receive(lane, ordinal);
        }
        settle_and_mark::<_, _, _, _, _, M::Output>(
          claim,
          Outcome::Unanswered(outcome.cast()),
          driver,
          &self.record,
          &mut self.letting,
          &mut caught,
        );
        self.letting.origins.push(origin);
        self.swept_items.push(item);
      }
    } else {
      for received in self.sweep_batch.drain(..) {
        match received.into_item() {
          Banded::Work(_, envelope) | Banded::Suspect(envelope) => {
            let (item, claim, origin) = envelope.open();
            self.letting.claims.push(claim);
            self.letting.origins.push(origin);
            self.swept_items.push(item);
          }
          Banded::Wake => {}
        }
      }
    }
    wake_caught(self.flusher.waker(), &mut caught);
    self.tell_caught(caught);
  }

  /// Resolves the launch as staffed after publishing the running snapshot rows, moving any stray
  /// launch errors to the guard.
  fn staff(&mut self, now: Moment, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
  fn unstaff(&mut self, index: MemberIndex, frame: &mut DriverFrame<M, G, L, Y, R>) {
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

  /// Finishes the team: closes remaining state, releases member and flusher handles, drops channel
  /// ends under catch, tells `Stopped`, answers `shutdown`, lets the downstream's clones go,
  /// disarms the frame guard, and hands every other caller value (the observer last) to
  /// `R::spawn_blocking`.
  fn finish(&mut self, now: Moment, detached: usize, frame: &mut DriverFrame<M, G, L, Y, R>) {
    // Handles on other teams' inputs, which go before anything else of this team's, its stop's
    // report included: a chain of teams that waits for its ends of input moves on.
    self.services.close();
    let mut caught = Vec::new();
    self.close_places(&mut caught);

    let left_marks = self.late.close();
    self
      .letting
      .origins
      .extend(left_marks.into_iter().map(|owed| owed.origin));
    // Settled here, with every other claim that the driver settles: a reply waits for no thread of
    // the blocking pool, and for no destructor that a guard runs there.
    self.letting.lends.extend(self.lends.close());
    self.letting.settle(&mut caught);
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

    if let Some(tx) = self.tx.take() {
      discard(tx);
    }
    if let Some(rx) = self.rx.take() {
      discard(rx);
    }
    if let Some(facts) = self.facts_tx.take() {
      discard(facts);
    }
    if let Some(facts) = self.facts_rx.take() {
      discard(facts);
    }

    let report = ShutdownReport::new(frame.finished.read(), detached);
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
        mem::take(&mut self.swept_items),
        mem::take(&mut self.untaken_errors),
        self.build.take(),
        observer,
      );
      if let Some(inlet) = frame.inlet.take() {
        guard = guard.with_finish_inlet(Box::new(inlet));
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

  fn act(&mut self, now: Moment, action: Action, frame: &mut DriverFrame<M, G, L, Y, R>) {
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
      Action::Refuse(outcome) => {
        if let Some(inlet) = frame.inlet.as_ref() {
          inlet.refuse(outcome);
        }
      }
      Action::Close => {
        if let Some(inlet) = frame.inlet.as_ref() {
          inlet.close(&mut self.letting.payloads);
        }
      }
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
