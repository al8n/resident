#![allow(dead_code, reason = "driven from step 2")]
//! What a member, or the flusher, tells its supervisor; and the team's record of words, which its
//! handles write and the supervisor's driver reads.

use core::{
  any::Any, convert::Infallible, fmt, future::pending, mem, panic::AssertUnwindSafe, pin::pin,
  task::Waker, time::Duration,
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

use crate::{
  Activity, Build, BuildFailure, CallbackKind, CallbackPanic, Claim, Downstream, Effective, Event,
  Fate, Generation, Limit, Loss, LossKind, Member, MemberIndex, MemberState, Observer, Outcome,
  Parent, Phase, ShutdownReport, Stopping, TeamLane, TeamOptions, Tiered, Unanswered, Unbuilt,
  Unstaffed, Work,
  cell::{DownstreamCell, LateMarks, Owed, ReceiverCell},
  claim::{Claims, Guarded, LateLends, Unlent, discard, dispose, let_go, wake_caught},
  event::{tell, tell_keeping},
  flusher::{self, Flusher, FlusherCell},
  heartbeat::{Heartbeat, Reading, RunWord, Sample, Standing},
  held::{Held, release},
  ledger::{Stage, TurnKind},
  member::{Caught, LaunchSlot},
  park::{self, MemberWaker, Raced},
  pooled::{Band, Banded, Caps, Inlet},
  quarantine::Quarantine,
  stop::StopSignal,
  supervisor::{Action, Change, Input, Supervisor, Timer},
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
  /// The stop's flag.
  pub(crate) stop: Stop,
  /// The live changes.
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

  /// Replaces the published snapshot rows under the record's lock.
  pub(crate) fn publish(&self, published: Published) {
    *lock(&self.published) = published;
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

/// One member's published snapshot row.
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
  /// How the team stops.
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
  /// No change written.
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
  /// What the supervisor is told.
  pub(crate) sample: Sample,
  /// The downstream cell read vacated.
  pub(crate) vacated: bool,
  /// The downstream cell read vacated, and may be refilled now: no mark that its generation owed
  /// the team's late marks waits there undrained.
  pub(crate) refill: bool,
}

/// A sample's one reading of `member`, whose count of turns is `turns`, in this order: its
/// `heartbeat`; its `run` word; its cells' word, which is its `downstream` cell's, read with that
/// cell's word "vacated", and whether the team's `late` marks were drained since its generation
/// last owed them a mark, in one hold of its lock; its heartbeat again; and what its `claims` hold.
/// It answers the second reading of the heartbeat, and a door's wait as parked only where the cells'
/// word read set between two EQUAL readings of the heartbeat: a write between the two says that the
/// member moved, and a wait it parked before that write may be gone.
pub(crate) fn sample<D, Origin, G: Claim>(
  member: Member,
  heartbeat: &Heartbeat,
  run: &RunWord,
  downstream: &DownstreamCell<D, Origin>,
  late: &LateMarks<Origin>,
  claims: &Claims<G>,
  turns: u64,
) -> Sampled {
  let before = heartbeat.read();
  let run = run.read();
  #[cfg(all(test, not(loom)))]
  tests::before_the_cells();
  let word = downstream.word(late);
  let after = heartbeat.read();
  Sampled {
    sample: Sample {
      member,
      heartbeat: after,
      run,
      parked: word.parked && before == after,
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
/// after the generation, and it holds nothing else.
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

  /// The generation's heartbeat.
  pub(crate) const fn heartbeat(&self) -> &Heartbeat {
    &self.heartbeat
  }

  /// The generation's stop signal.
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
/// drops a caller's value: what an act lets go, it puts in the [`Letting`] lists that its caller
/// hands it.
pub(crate) struct Reach<T, L: Lane, Y: Policy<L>, G: Claim, D> {
  member: Member,
  words: Arc<Words>,
  waker: std::sync::Arc<MemberWaker>,
  claims: Arc<Claims<G>>,
  receiver: Arc<ReceiverCell<T, L, Y>>,
  downstream: Arc<DownstreamCell<D, G::Origin>>,
}

/// What the driver's acts let go of, each kind in a list of its own, for its caller's guard to drop,
/// each under a catch: no act drops a caller's value.
pub(crate) struct Letting<T, L: Lane, Y: Policy<L>, G: Claim, D> {
  /// Clones of the downstream.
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
  /// What a caller's code panicked with on the driver's path, once its message was read.
  pub(crate) payloads: Vec<Box<dyn core::any::Any + Send>>,
}

impl<T, L: Lane, Y: Policy<L>, G: Claim, D> Letting<T, L, Y, G, D> {
  /// Whether no list holds anything.
  pub(crate) fn is_empty(&self) -> bool {
    self.clones.is_empty()
      && self.receivers.is_empty()
      && self.origins.is_empty()
      && self.claims.is_empty()
      && self.lends.is_empty()
      && self.payloads.is_empty()
  }
}

impl<T, L: Lane, Y: Policy<L>, G: Claim, D> Drop for Letting<T, L, Y, G, D> {
  /// Never unwinds: what the lists still hold, where no guard took it first, is let go here, each
  /// under a catch, with nobody to tell. A claim of a generation that never served reads
  /// `Dropped`, through its own guard; a claim that a late lend handed to the team reads its own
  /// outcome.
  fn drop(&mut self) {
    self.clones.drain(..).for_each(discard);
    self.receivers.drain(..).for_each(discard);
    self.origins.drain(..).for_each(discard);
    self.claims.drain(..).for_each(drop);
    self.lends.drain(..).for_each(drop);
    self.payloads.drain(..).for_each(dispose);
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
      payloads: Vec::new(),
    }
  }
}

/// What an act of the driver's reaches of the whole team: its flusher's waker, and its record.
#[derive(Clone, Copy)]
pub(crate) struct TeamWords<'a> {
  /// The team's flusher waker.
  pub(crate) flusher: &'a Waker,
  /// The team's record.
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
    }
  }

  /// The generation.
  pub(crate) const fn member(&self) -> Member {
    self.member
  }

  /// Its words, as its member shares them.
  pub(crate) const fn words(&self) -> &Arc<Words> {
    &self.words
  }

  /// Its heartbeat.
  pub(crate) fn heartbeat(&self) -> &Heartbeat {
    self.words.heartbeat()
  }

  /// Its waker, with its run word.
  pub(crate) const fn waker(&self) -> &std::sync::Arc<MemberWaker> {
    &self.waker
  }

  /// Its stop signal.
  pub(crate) fn stop(&self) -> &StopSignal {
    self.words.stop()
  }

  /// Its claims.
  pub(crate) const fn claims(&self) -> &Arc<Claims<G>> {
    &self.claims
  }

  /// Its receiver cell.
  pub(crate) const fn receiver(&self) -> &Arc<ReceiverCell<T, L, Y>> {
    &self.receiver
  }

  /// Its downstream cell.
  pub(crate) const fn downstream(&self) -> &Arc<DownstreamCell<D, G::Origin>> {
    &self.downstream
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
  pub(crate) fn enlist_failed(
    &self,
    record: &Record,
    letting: &mut Letting<T, L, Y, G, D>,
    caught: &mut Vec<Caught>,
  ) {
    record.faulted();
    self.receiver.close(caught);
    if let Some(clone) = self.downstream.close(caught).rested {
      letting.clones.push(clone);
    }
  }

  /// A pass: for `Woken`, the receiver cell's parked wait is let go, and a fresh receiver from
  /// `fresh_receiver` rests in its place. For every standing, and only where the downstream cell
  /// reads a door's wait parked, a fresh clone, which `make_clone` makes from the driver's own,
  /// under a catch, takes the old one's place; whichever clone is not kept goes to the lists. Then
  /// the team's flusher waker is called: always for `Woken`, and else only where a clone was
  /// changed. It wakes no member itself: the cells do. A clone that panics moves the team's count
  /// in its record, and goes into `caught`, as a `Clone`: that step does nothing more.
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
    let mut changed = false;
    if self.downstream.is_parked() {
      // The closure runs the caller's clone alone, and touches nothing of the crate's.
      match catch_unwind(AssertUnwindSafe(make_clone)) {
        Ok(fresh) => match self.downstream.pass_on(fresh, caught) {
          Ok(old) => {
            letting.clones.push(old);
            changed = true;
          }
          Err(fresh) => letting.clones.push(fresh),
        },
        Err(payload) => {
          team.record.faulted();
          caught.push(Caught::new(CallbackKind::Clone, payload));
        }
      }
    }
    if woken || changed {
      wake_caught(team.flusher, caught);
    }
  }

  /// The generation's reclaim, whole. The downstream cell is closed FIRST, and the clone that
  /// rested there goes to the lists. Then the claims are closed with `outcome`: each that comes
  /// back is settled so, and its `settled` mark carries that outcome's fate; and each mark that a
  /// member's settle left owed in its place comes back with them. Where a mark's first place is the
  /// one that the close named for an act in flight, the mark waits in the cell for that act, and
  /// every other is told at once, on `driver`, the driver's own clone. Then the receiver cell is
  /// closed. Then the team's flusher waker is called.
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
    if let Some(clone) = closing.rested {
      letting.clones.push(clone);
    }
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
    self.receiver.close(caught);
    wake_caught(team.flusher, caught);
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
          self.enlist_failed(record, letting, caught);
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

/// What the supervisor's driver hands to `R::spawn_blocking` so no caller destructor runs on the
/// supervisor's task.
///
/// Its `Drop` lets every downstream clone go FIRST, then receivers, unserved claims, late lends,
/// origins, swept items, untaken build errors, caught panic payloads, and the build factory — each
/// under a catch of its own, telling the observer any panic — and lets the observer go last.
pub(crate) struct Guard<T, L: Lane, Y: Policy<L>, G: Claim, D, I = (), E = (), B = ()> {
  letting: Letting<T, L, Y, G, D>,
  items: Vec<I>,
  build_errors: Vec<BuildFailure<E>>,
  build: Option<std::sync::Arc<B>>,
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
      observer: Held::new(observer),
    }
  }

  /// Whether the guard holds nothing of a caller's to drop.
  pub(crate) fn is_empty(&self) -> bool {
    self.letting.is_empty()
      && self.items.is_empty()
      && self.build_errors.is_empty()
      && self.build.is_none()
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
  /// Never unwinds: every downstream clone goes first, then the rest, each under a catch of its
  /// own; the observer goes last.
  fn drop(&mut self) {
    for clone in self.letting.clones.drain(..) {
      drop_telling(clone, &self.observer);
    }
    for receiver in self.letting.receivers.drain(..) {
      drop_telling(receiver, &self.observer);
    }
    for claim in self.letting.claims.drain(..) {
      let mut caught = Vec::new();
      claim.settle(Outcome::Unanswered(Unanswered::Dropped), &mut caught);
      for item in caught {
        tell_guard_caught(&self.observer, item);
      }
    }
    for unlent in self.letting.lends.drain(..) {
      let mut caught = Vec::new();
      if let Some(owed) = unlent.settle(&mut caught) {
        let_go(owed.origin, CallbackKind::Drop, &mut caught);
      }
      for item in caught {
        tell_guard_caught(&self.observer, item);
      }
    }
    for origin in self.letting.origins.drain(..) {
      drop_telling(origin, &self.observer);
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

  /// Whether there is nothing to drop.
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

/// A pooled team's per-generation reach.
type PoolReach<I, G, L, Y, D> = Reach<Banded<I, G, L>, Band<L>, Y, G, D>;
/// A pooled team's letting lists.
type PoolLetting<I, G, L, Y, D> = Letting<Banded<I, G, L>, Band<L>, Y, G, D>;
/// A pooled team's channel sender.
type PoolSender<I, G, L, Y> = Sender<Banded<I, G, L>, Band<L>, Y>;
/// A pooled team's channel receiver.
type PoolReceiver<I, G, L, Y> = Receiver<Banded<I, G, L>, Band<L>, Y>;
/// The runtime's handle for a spawned async task.
type TaskHandle<R> = <<R as RuntimeLite>::Spawner as AsyncSpawner>::JoinHandle<()>;

/// The supervisor driver's list of armed timers (at most `2w + 3` entries).
#[derive(Debug, Default)]
pub(crate) struct Timers {
  armed: Vec<(Timer, Moment, u64)>,
  seq: u64,
}

impl Timers {
  /// Empty timer list.
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Arms `timer` for `at`, replacing any prior arming of the same timer.
  pub(crate) fn arm(&mut self, timer: Timer, at: Moment) {
    self.armed.retain(|&(armed, ..)| armed != timer);
    self.seq = self.seq.saturating_add(1);
    self.armed.push((timer, at, self.seq));
  }

  /// Disarms `timer`, if armed.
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

/// The first value in the supervisor task's frame: created BEFORE `R::spawn` and moved into the
/// driver's future so a runtime that drops the task unpolled or mid-run still aborts the team
/// cleanly.
///
/// It owns everything it needs and borrows nothing from the driver frame. On drop while active, it
/// closes the inlet (recording `Stopped(Aborting)` if no refusal stands), raises every member's
/// stop signal, closes late marks, late lends, and the flusher cell, aborts spawned task handles,
/// closes launch error slots, cancels any pending launch oneshot, and answers any pending shutdown
/// caller. It sets no fence and settles no in-flight or queued claims.
pub(crate) struct FrameGuard<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>, D, E, R: RuntimeLite> {
  pub(crate) active: bool,
  pub(crate) inlet: Arc<Inlet<I, G, L, Y>>,
  pub(crate) record: Arc<Record>,
  pub(crate) late: Arc<LateMarks<G::Origin>>,
  pub(crate) lends: Arc<LateLends<G>>,
  pub(crate) flusher_cell: Arc<FlusherCell<D>>,
  pub(crate) finished: Arc<Finished>,
  pub(crate) stops: Vec<Option<Arc<Words>>>,
  pub(crate) member_handles: Vec<Option<TaskHandle<R>>>,
  pub(crate) flusher_handle: Option<TaskHandle<R>>,
  pub(crate) shutdown_tx: Option<oneshot::Sender<ShutdownReport>>,
  pub(crate) launch_tx: Option<oneshot::Sender<Result<(), Unstaffed<E>>>>,
  pub(crate) launch_slots: Vec<Arc<LaunchSlot<E>>>,
}

impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>, D, E, R: RuntimeLite> Drop
  for FrameGuard<I, G, L, Y, D, E, R>
{
  fn drop(&mut self) {
    if !self.active {
      return;
    }
    let mut payloads = Vec::new();
    self.inlet.close(&mut payloads);
    payloads.drain(..).for_each(dispose);

    let mut caught = Vec::new();
    for words in self.stops.iter().flatten() {
      words.stop().raise(&mut caught);
    }
    for item in caught {
      dispose(item.into_payload());
    }

    for owed in self.late.close() {
      discard(owed.origin);
    }
    drop(self.lends.close());
    if let Some(clone) = self.flusher_cell.close() {
      discard(clone);
    }
    for handle in self.member_handles.drain(..).flatten() {
      handle.abort();
    }
    if let Some(handle) = self.flusher_handle.take() {
      handle.abort();
    }
    for slot in &self.launch_slots {
      if let Some(error) = slot.close_and_take() {
        discard(error);
      }
    }
    drop(self.launch_tx.take());
    let detached = self.record.mark_stopped_and_detached();
    if let Some(tx) = self.shutdown_tx.take() {
      let report = ShutdownReport::new(self.finished.read(), detached);
      let _ = tx.send(report);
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

/// Inputs bundled to construct [`Driver`].
pub(crate) struct DriverConfig<
  R: RuntimeLite,
  B: Build,
  G: Claim,
  D,
  L: TeamLane,
  Y: Policy<Band<L>>,
> where
  B::State: Work,
{
  pub(crate) launch: R::Instant,
  pub(crate) team_options: TeamOptions,
  pub(crate) supervisor: Supervisor,
  pub(crate) initial_actions: Vec<Action>,
  pub(crate) facts_tx: UnboundedSender<Fact>,
  pub(crate) facts_rx: UnboundedReceiver<Fact>,
  pub(crate) tx: PoolSender<<B::State as Work>::Item, G, L, Y>,
  pub(crate) rx: PoolReceiver<<B::State as Work>::Item, G, L, Y>,
  pub(crate) caps: Arc<Caps<L>>,
  pub(crate) quarantine: Arc<Quarantine>,
  pub(crate) record: Arc<Record>,
  pub(crate) late: Arc<LateMarks<G::Origin>>,
  pub(crate) lends: Arc<LateLends<G>>,
  pub(crate) flusher: Flusher<D>,
  pub(crate) driver_clone: D,
  pub(crate) build: std::sync::Arc<B>,
  pub(crate) observer: std::sync::Arc<dyn Observer>,
  #[cfg(all(feature = "test-util", not(loom)))]
  pub(crate) stepper: Option<std::sync::Arc<crate::stepper::Core>>,
}

/// The pooled team's supervisor driver task, running on `R`.
pub(crate) struct Driver<R: RuntimeLite, B: Build, G: Claim, D, L: TeamLane, Y: Policy<Band<L>>>
where
  B::State: Work,
{
  launch: R::Instant,
  team_options: TeamOptions,
  supervisor: Supervisor,
  initial_actions: Vec<Action>,
  timers: Timers,
  facts_tx: Held<UnboundedSender<Fact>>,
  facts_rx: UnboundedReceiver<Fact>,
  tx: Option<PoolSender<<B::State as Work>::Item, G, L, Y>>,
  rx: Option<PoolReceiver<<B::State as Work>::Item, G, L, Y>>,
  caps: Arc<Caps<L>>,
  quarantine: Arc<Quarantine>,
  record: Arc<Record>,
  late: Arc<LateMarks<G::Origin>>,
  lends: Arc<LateLends<G>>,
  flusher: Flusher<D>,
  flusher_generation: Option<u64>,
  flusher_ended: bool,
  flusher_flushed: bool,
  driver_clone: Option<D>,
  build: Option<std::sync::Arc<B>>,
  observer: Option<std::sync::Arc<dyn Observer>>,
  places: Vec<Option<DriverPlace<<B::State as Work>::Item, G, L, Y, D>>>,
  totals: Vec<MemberTotals>,
  pending_enlist: VecDeque<Member>,
  owed_fences: VecDeque<Member>,
  immediate_inputs: VecDeque<Input>,
  letting: PoolLetting<<B::State as Work>::Item, G, L, Y, D>,
  swept_items: Vec<<B::State as Work>::Item>,
  untaken_errors: Vec<BuildFailure<B::Error>>,
  sweep_batch: crate::pooled::Batch<<B::State as Work>::Item, G, L>,
  finished: bool,
  #[cfg(all(feature = "test-util", not(loom)))]
  stepper: Option<std::sync::Arc<crate::stepper::Core>>,
}

impl<R, B, G, D, L, Y> Driver<R, B, G, D, L, Y>
where
  R: RuntimeLite,
  B: Build,
  B::State: Work<Stream = ()>,
  <B::State as Work>::Item: Send + 'static,
  <B::State as Work>::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
  G: Claim<Answer = <B::State as Work>::Answer, Fault = <B::State as Work>::Fault>,
  D: Downstream<G::Origin, <B::State as Work>::Output>,
  L: TeamLane,
  Y: Policy<Band<L>>,
{
  /// Creates the driver from its launch configuration.
  pub(crate) fn new(config: DriverConfig<R, B, G, D, L, Y>) -> Self {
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
      facts_rx: config.facts_rx,
      tx: Some(config.tx),
      rx: Some(config.rx),
      caps: config.caps,
      quarantine: config.quarantine,
      record: config.record,
      late: config.late,
      lends: config.lends,
      flusher: config.flusher,
      flusher_generation: None,
      flusher_ended: true,
      flusher_flushed: false,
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
      None::<std::sync::Arc<B>>,
      std::sync::Arc::clone(observer),
    );
    R::spawn_blocking(move || drop(guard)).detach();
  }

  /// Writes the current supervisor state into the record's published snapshot rows.
  fn publish(&self, now: Moment) {
    let width = self.supervisor.width();
    let mut members = Vec::with_capacity(width);
    for at in 0..width {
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
      members.push(PublishedMember {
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
      });
    }
    self.record.publish(Published {
      phase: self.supervisor.phase(),
      stall_timeout: self.supervisor.stall_timeout(),
      build_timeout: self.supervisor.build_timeout(),
      members,
      detached: self.supervisor.detached(),
    });
  }

  /// Runs the supervisor driver task to completion.
  pub(crate) async fn run(
    mut self,
    mut frame: FrameGuard<<B::State as Work>::Item, G, L, Y, D, B::Error, R>,
  ) {
    let initial = mem::take(&mut self.initial_actions);
    self.run_actions(Moment::from_nanos(0), initial, &mut frame);
    self.drain_owed_and_immediate(Moment::from_nanos(0), &mut frame);
    if !self.finished {
      self.publish(Moment::from_nanos(0));
      self.hand_over();
    }

    let mut sleep = pin!(R::sleep_until(self.launch));
    let mut sleep_at: Option<R::Instant> = None;

    while !self.finished {
      let deadline = self.timers.deadline(self.launch);
      let raced = if let Some(instant) = deadline {
        if sleep_at != Some(instant) {
          sleep.as_mut().reset(instant);
          sleep_at = Some(instant);
        }
        park::race(self.facts_rx.recv(), sleep.as_mut()).await
      } else {
        park::race(self.facts_rx.recv(), pending::<R::Instant>()).await
      };

      for left in raced.left {
        if let Some(payload) = left.into_inner() {
          let panicked = CallbackPanic::read(CallbackKind::Waker, &*payload);
          self.letting.payloads.push(payload);
          self.tell_event(&Event::CallbackPanicked(panicked));
        }
      }

      let now = self.now();
      match raced.raced {
        Ok(Raced::First(Some(fact))) => {
          self.note_fact(&fact);
          self.feed(now, Input::Fact(fact), &mut frame);
          self.drain_facts(now, &mut frame);
          self.fire_due(now, &mut frame);
        }
        Ok(Raced::First(None)) => {
          self.fire_due(now, &mut frame);
          if self.timers.deadline(self.launch).is_none() {
            break;
          }
        }
        Ok(Raced::Second(_)) => {
          sleep_at = None;
          self.drain_facts(now, &mut frame);
          self.fire_due(now, &mut frame);
        }
        Err(payload) => {
          sleep_at = None;
          if let Some(payload) = payload.into_inner() {
            let panicked = CallbackPanic::read(CallbackKind::Waker, &*payload);
            self.letting.payloads.push(payload);
            self.tell_event(&Event::CallbackPanicked(panicked));
          }
          self.drain_facts(now, &mut frame);
          self.fire_due(now, &mut frame);
        }
      }

      if !self.finished {
        self.hand_over();
      }
    }
  }

  /// Notes flusher end/flush facts before handing them to the supervisor.
  fn note_fact(&mut self, fact: &Fact) {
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
      Fact::Built(_)
      | Fact::Unbuilt(_, _)
      | Fact::Lost { .. }
      | Fact::Crashed(_)
      | Fact::Recovered { .. }
      | Fact::Late(_)
      | Fact::Exited { .. } => {}
    }
  }

  /// Drains all facts currently queued in `facts_rx`, oldest first, before any timer.
  fn drain_facts(
    &mut self,
    now: Moment,
    frame: &mut FrameGuard<<B::State as Work>::Item, G, L, Y, D, B::Error, R>,
  ) {
    while !self.finished {
      match self.facts_rx.try_recv() {
        Ok(fact) => {
          self.note_fact(&fact);
          self.feed(now, Input::Fact(fact), frame);
        }
        Err(_) => break,
      }
    }
  }

  /// Fires every armed timer whose moment has arrived (`moment <= now`), earliest first.
  fn fire_due(
    &mut self,
    now: Moment,
    frame: &mut FrameGuard<<B::State as Work>::Item, G, L, Y, D, B::Error, R>,
  ) {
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
  fn run_sample(
    &mut self,
    now: Moment,
    frame: &mut FrameGuard<<B::State as Work>::Item, G, L, Y, D, B::Error, R>,
  ) {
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

  /// Feeds one input to the supervisor, runs all resulting actions, drains any owed `Fenced` and
  /// immediate inputs in order, and publishes the updated snapshot rows.
  fn feed(
    &mut self,
    now: Moment,
    input: Input,
    frame: &mut FrameGuard<<B::State as Work>::Item, G, L, Y, D, B::Error, R>,
  ) {
    if self.finished {
      return;
    }
    let actions = self.supervisor.handle(now, input);
    self.run_actions(now, actions, frame);
    self.drain_owed_and_immediate(now, frame);
    if !self.finished {
      self.publish(now);
    }
  }

  /// Runs every owed `Fenced` first, then any immediate input produced by an action (such as a
  /// failed spawn), before returning to the next fact or timer.
  fn drain_owed_and_immediate(
    &mut self,
    now: Moment,
    frame: &mut FrameGuard<<B::State as Work>::Item, G, L, Y, D, B::Error, R>,
  ) {
    while !self.finished {
      if let Some(member) = self.owed_fences.pop_front() {
        let actions = self.supervisor.handle(now, Input::Fenced(member));
        self.run_actions(now, actions, frame);
        continue;
      }
      if let Some(input) = self.immediate_inputs.pop_front() {
        let actions = self.supervisor.handle(now, input);
        self.run_actions(now, actions, frame);
        continue;
      }
      break;
    }
  }

  /// Runs each action returned by the supervisor, in order.
  fn run_actions(
    &mut self,
    now: Moment,
    actions: Vec<Action>,
    frame: &mut FrameGuard<<B::State as Work>::Item, G, L, Y, D, B::Error, R>,
  ) {
    for action in actions {
      self.act(now, action, frame);
      if self.finished {
        break;
      }
    }
  }

  /// Placeholder for deferred enlistment retry; completed with the action table.
  fn enlist_pending(&mut self) {}

  /// Runs one action of the supervisor's.
  fn act(
    &mut self,
    _now: Moment,
    action: Action,
    _frame: &mut FrameGuard<<B::State as Work>::Item, G, L, Y, D, B::Error, R>,
  ) {
    match action {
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
      Action::Spawn(_)
      | Action::Enlist(_)
      | Action::Reclaim { .. }
      | Action::PassOn { .. }
      | Action::Flush { .. }
      | Action::SpawnFlusher
      | Action::Cancel(_)
      | Action::Signal(_)
      | Action::Refuse(_)
      | Action::Close
      | Action::Sweep(_)
      | Action::Staff
      | Action::Unstaff(_)
      | Action::Finish { .. } => {}
    }
  }
}

#[cfg(all(test, not(loom)))]
pub(crate) mod tests;
