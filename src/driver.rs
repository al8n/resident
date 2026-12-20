#![allow(dead_code, reason = "driven from step 2")]
//! What a member, or the flusher, tells its supervisor; and the team's record of words, which its
//! handles write and the supervisor's driver reads.

use core::{any::Any, convert::Infallible, panic::AssertUnwindSafe, task::Waker, time::Duration};
use std::panic::catch_unwind;

use fairlane::{Lane, Policy, Receiver};
use futures_channel::mpsc::UnboundedSender;
use smol_bytes::Utf8Bytes;

use crate::{
  BuildFailure, CallbackKind, CallbackPanic, Claim, Downstream, Event, Fate, Limit, LossKind,
  Member, Observer, Outcome, Parent, Stopping, Unanswered, Unbuilt,
  cell::{DownstreamCell, LateMarks, Owed, ReceiverCell},
  claim::{Claims, Guarded, Unlent, discard, dispose, let_go, wake_caught},
  event::tell,
  flusher::FlusherCell,
  heartbeat::{Heartbeat, Reading, RunWord, Sample, Standing},
  held::{Held, release},
  ledger::{Stage, TurnKind},
  member::Caught,
  park::MemberWaker,
  stop::StopSignal,
  supervisor::Change,
  sync::{Arc, AtomicBool, AtomicU64, AtomicUsize, Mutex, Ordering, lock},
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

#[cfg(all(test, not(loom)))]
pub(crate) mod tests;
