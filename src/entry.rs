//! An open stream of a keyed team, as its producers, its member and the team's driver share it:
//! where its items stand, what it leaves to whoever runs an act of it, and the ports through which
//! an item's guard reaches its stream, and a stream its table.
//!
//! # The words
//!
//! A stream's [`Entry`] holds its words under one lock of its own, and each door is one hold of it:
//! no door reads a word in one hold, and writes what it decided in another. Three things follow.
//!
//! - **A stream that has work is listed once.** Every door that can make it so ends by listing it,
//!   in the same hold, where it is not listed yet: a commit, a check-in, a promotion, a handing off.
//!   In that last line a stream of a pipelined team asks for a member to prepare its next item too,
//!   where it does not ask yet.
//! - **What waits at a stop is counted.** The same last line counts the stream among those that
//!   keep the team from its end, and out again.
//! - **A stream's state has one owner:** the entry, where it rests, or the member that it is out
//!   with. A member brings it back to an open entry; from a closed one it gets it back, and drops it.
//!
//! Under the table's lock the table publishes its own decisions here, through [`Cells`]. The words
//! are locked after the table, and before the lists; two entries' words are never held at once. No
//! code of a caller's runs under them: what a door takes out is answered.
//!
//! # Around the queue
//!
//! No lock spans a stream's queue and its words, so the order of the two decides. A send commits to
//! the queue, and then counts, by [`committed`](Entry::committed). A take is checked out, and then
//! popped. A close is [`close_with`](Entry::close_with); the queue's own close;
//! [`lift`](Entry::lift), of what rests between the queue and the turns; the queue's drain, to the
//! end; [`counted_in`](Entry::counted_in), with every item that the queue ever took; the claims of
//! what was lifted and drained, handed over; and [`swept`](Entry::swept). At a graceful stop the
//! queue closes first, and is then counted in. The queue's total is read only after its close has
//! returned: from then on it is final.
//!
//! # A fate that a caller's thread completes
//!
//! No end of the team waits for a caller's thread. So a fate that such a thread completes is owed
//! to the team's late marks inside the very hold that completed it: the team's own count of that
//! stream comes before the hold, and has the fate; or after it, and the last flush, which comes
//! later still, finds the fate in that list. Hence the late marks' lock is taken under a stream's
//! words too. It is the last that any door takes.

use core::{convert::Infallible, mem, num::NonZeroUsize, panic::AssertUnwindSafe, task::Waker};
use std::{
  panic::catch_unwind,
  sync::{Arc, PoisonError, Weak},
};

use fairlane::{DefaultPolicy, Quota, Received, Receiver, ReserveOwned, Sender, Single};
use hybrid_array::ArraySize;

use crate::{
  CallbackKind, Claim, Displacement, Fate, Member, OutcomeKind, Unanswered,
  between::{Between, Lifts, Straight},
  cell::{LateMarks, Owed},
  claim::{discard, dispose, let_go, wake_caught},
  held::Held,
  lists::{Lists, Ticket},
  member::Caught,
  pooled::Envelope,
  streams::{Cells, Dropper, Hold, Locked, Opening, Seal, StreamId},
  sync::{AtomicBool, Mutex, Ordering, lock},
};

mod ahead;
pub(crate) use ahead::{Ahead, Claimed, Kept, Made};

/// Where an item was first received, and how it stands to its stream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Position {
  /// Its lane's index, in the caller's vocabulary.
  pub(crate) lane: usize,
  /// Its ordinal: in its lane, or in its stream where it has one.
  pub(crate) ordinal: u64,
  /// Whether it ends its stream.
  pub(crate) last: bool,
  /// Whether it has a stream.
  pub(crate) streamed: bool,
}

impl Position {
  /// The place of an item that has no stream: `ordinal` of the lane at `lane`.
  pub(crate) const fn in_lane(lane: usize, ordinal: u64) -> Self {
    Self {
      lane,
      ordinal,
      last: false,
      streamed: false,
    }
  }
}

/// A stream's fate, to be told once: under the origin and the place of the item that names it.
pub(crate) struct Ending<O> {
  /// What the item that names it was filed under. Whoever tells the fate lets it go, under a catch.
  pub(crate) origin: O,
  /// Where that item stands.
  pub(crate) at: Position,
  /// What became of the stream.
  pub(crate) fate: Fate,
}

/// The wakes that a door owes. A door answers them, and its caller makes them once every lock of
/// the team's is let go. One wake needs no allocation.
#[must_use = "a wake that is owed is made once the locks are let go"]
pub(crate) struct Wakes {
  one: Option<Waker>,
  more: Vec<Waker>,
}

impl Wakes {
  /// No wake.
  pub(crate) const fn none() -> Self {
    Self {
      one: None,
      more: Vec::new(),
    }
  }

  /// Whether no wake is owed.
  pub(crate) const fn is_none(&self) -> bool {
    self.one.is_none() && self.more.is_empty()
  }

  /// `waker` is owed a wake too, after those that are owed already.
  pub(crate) fn push(&mut self, waker: Waker) {
    if self.is_none() {
      self.one = Some(waker);
    } else {
      self.more.push(waker);
    }
  }

  /// Every wake of `other` is owed too, after those that are owed already.
  pub(crate) fn join(&mut self, other: Self) {
    for waker in other.one.into_iter().chain(other.more) {
      self.push(waker);
    }
  }

  /// Wakes each, in order, and then lets each go, each under a catch: what a wake, or a waker's
  /// drop, panicked with goes into `caught`, as a `Waker`. It is called with no lock held.
  pub(crate) fn wake(self, caught: &mut Vec<Caught>) {
    for waker in self.one.iter().chain(&self.more) {
      wake_caught(waker, caught);
    }
    for waker in self.one.into_iter().chain(self.more) {
      let_go(waker, CallbackKind::Waker, caught);
    }
  }
}

/// A value of the caller's that an act lets go last, its type erased.
pub(crate) trait Goes: Send {
  /// Lets it go, under a catch: what its drop panicked with goes into `caught`. It never unwinds.
  fn go(self: Box<Self>, caught: &mut Vec<Caught>);
}

/// One value, which is let go under a catch, as a `Drop`.
pub(crate) struct One<T>(pub(crate) T);

impl<T: Send> Goes for One<T> {
  fn go(self: Box<Self>, caught: &mut Vec<Caught>) {
    let Self(value) = *self;
    let_go(value, CallbackKind::Drop, caught);
  }
}

/// Values of one kind, each of which is let go under a catch of its own, as a `Drop`.
pub(crate) struct Each<T>(pub(crate) Vec<T>);

impl<T: Send> Goes for Each<T> {
  fn go(self: Box<Self>, caught: &mut Vec<Caught>) {
    let Self(values) = *self;
    for value in values {
      let_go(value, CallbackKind::Drop, caught);
    }
  }
}

/// A mark that nobody tells: what it holds goes, each under a catch of its own.
impl<O: Send> Goes for Owed<O> {
  fn go(self: Box<Self>, caught: &mut Vec<Caught>) {
    let owed = *self;
    owed.let_go(caught);
  }
}

/// What an act lets go last, once every wake, reply and mark that it owes is made: values of the
/// caller's, in the order they came.
///
/// Dropped as it is, it lets each go under a catch, with nobody to tell.
#[derive(Default)]
pub(crate) struct Spent(Vec<Box<dyn Goes>>);

impl Spent {
  /// Whether it holds nothing.
  pub(crate) const fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  /// `value` goes too, after what goes already.
  pub(crate) fn push(&mut self, value: impl Goes + 'static) {
    self.0.push(Box::new(value));
  }

  /// What `other` holds goes too, after what goes already.
  pub(crate) fn join(&mut self, mut other: Self) {
    self.0.append(&mut other.0);
  }

  /// Lets each go, in order, each under a catch of its own: what one panicked with goes into
  /// `caught`.
  pub(crate) fn let_go(mut self, caught: &mut Vec<Caught>) {
    for value in mem::take(&mut self.0) {
      value.go(caught);
    }
  }
}

impl Drop for Spent {
  /// Never unwinds: each goes under a catch, with nobody to tell.
  fn drop(&mut self) {
    let mut caught = Vec::new();
    for value in mem::take(&mut self.0) {
      value.go(&mut caught);
    }
    for caught in caught {
      dispose(caught.into_payload());
    }
  }
}

/// What a run of the table's answers leaves to its runner, which does it once its own item is
/// settled and told: each stream's fate that the run completed, to be told; how many claims it
/// handed to the team's late lends, to be worked off; and what goes last. Empty, it allocates
/// nothing.
///
/// Dropped as it is, it tells nothing, and lets each origin go under a catch, with nobody to tell.
#[must_use = "its runner tells each fate, works off what was handed, and lets the rest go"]
pub(crate) struct After<O> {
  /// Each fate that is to be told.
  pub(crate) endings: Vec<Ending<O>>,
  /// How many claims were handed to the late lends.
  pub(crate) handed: usize,
  /// What goes last.
  pub(crate) spent: Spent,
}

impl<O> Default for After<O> {
  fn default() -> Self {
    Self {
      endings: Vec::new(),
      handed: 0,
      spent: Spent::default(),
    }
  }
}

impl<O> Drop for After<O> {
  /// Never unwinds: each origin goes under a catch, with nobody to tell, and then the rest does.
  fn drop(&mut self) {
    for Ending { origin, .. } in self.endings.drain(..) {
      discard(origin);
    }
  }
}

/// The team's stream table, as a stream reaches it: the types of its keys and its scopes erased.
/// Each door takes the table's lock, so it is called with no lock held.
pub(crate) trait Hears<O>: Send + Sync {
  /// An item of the stream was settled, and lowered its count; `last`: it was the stream's last.
  /// `by`: the member in whose turn it was. What the table's answer leaves is its caller's to do.
  fn settled(
    &self,
    id: StreamId,
    last: bool,
    by: Option<Member>,
    caught: &mut Vec<Caught>,
  ) -> After<O>;

  /// A reserve, or a permit, of the stream went unsent, and lowered its count; `ending`: it would
  /// have ended the stream. It is called on a caller's thread alone, and does whatever the table's
  /// answer leaves.
  fn dropped(&self, id: StreamId, ending: bool, caught: &mut Vec<Caught>);

  /// An item of the stream was refused at its send, for `cause`, which interrupts the stream. It is
  /// called on a caller's thread alone, and does whatever the table's answer leaves.
  fn refused(&self, id: StreamId, cause: Displacement, caught: &mut Vec<Caught>);
}

/// A stream, as the guard of one of its items reaches it: the types of its queue and its state
/// erased.
pub(crate) trait Streamed<O>: Send + Sync {
  /// The item at `at` is about to be settled as `kind`; `counts`: it names the stream's fate, as an
  /// item that came to a turn does. It is called before the claim's `settle`. Where the stream's
  /// table must hear of it, the table is told here, and what its answer leaves is the caller's.
  fn settling(
    &self,
    at: Position,
    kind: OutcomeKind,
    counts: bool,
    caught: &mut Vec<Caught>,
  ) -> After<O>;

  /// The `settled` mark of the item at `at` was told: its call returned, or panicked. Answers an
  /// origin that goes, where one does; and the stream's fate, where this mark completed it.
  fn told(&self, origin: O, at: Position, counts: bool) -> (Option<O>, Option<Ending<O>>);
}

/// What a take, or a drain, of a stream's queue brings.
type Batch<I, G> = Vec<Received<Envelope<I, G>, Single>>;

/// One stream's queue: a channel of one lane, of which the entry holds both halves. So the channel
/// never ends by a half that goes while the stream stands, and nobody but whoever runs the stream's
/// close, or a graceful stop, closes it.
pub(crate) struct Queue<I, G: Claim> {
  tx: Held<Sender<Envelope<I, G>>>,
  rx: Held<Receiver<Envelope<I, G>>>,
}

impl<I, G: Claim> Queue<I, G> {
  /// A queue that holds `depth` items. None where no ring of that depth can be laid out, or
  /// allocated.
  pub(crate) fn new(depth: NonZeroUsize) -> Option<Self> {
    let (tx, rx) = fairlane::bounded(depth).ok()?;
    Some(Self {
      tx: Held::new(tx),
      rx: Held::new(rx),
    })
  }

  fn tx(&self) -> &Sender<Envelope<I, G>> {
    self
      .tx
      .get()
      .expect("a queue keeps its halves until it goes")
  }

  fn rx(&self) -> &Receiver<Envelope<I, G>> {
    self
      .rx
      .get()
      .expect("a queue keeps its halves until it goes")
  }

  /// Room for one item, waited for where there is none.
  pub(crate) fn reserve(&self) -> ReserveOwned<Envelope<I, G>, Single, DefaultPolicy<Single>> {
    self.tx().reserve_owned(Single)
  }

  /// Takes the next item into `into`, where one is queued. It wakes the reserve that it made room
  /// for, under a catch: a waker that panics leaves the item in `into`.
  pub(crate) fn pop(&self, into: &mut Batch<I, G>, caught: &mut Vec<Caught>) {
    // The closure takes into a list that keeps what it took, and the receiver stays whole. Nothing
    // to take, for now or for good, is no error here: `into` says so.
    let taken = catch_unwind(AssertUnwindSafe(|| {
      self.rx().try_recv_many(into, Quota::up_to(1))
    }));
    if let Err(payload) = taken {
      caught.push(Caught::new(CallbackKind::Waker, payload));
    }
  }

  /// Closes the queue: nothing is committed to it once this returns, and what it holds can still be
  /// taken. It wakes every reserve that waits, under a catch.
  pub(crate) fn close(&self, caught: &mut Vec<Caught>) {
    // The closure closes the channel alone, which is closed before a waker of it runs.
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| self.tx().close())) {
      caught.push(Caught::new(CallbackKind::Waker, payload));
    }
  }

  /// Takes everything that the queue holds into `into`.
  pub(crate) fn drain(&self, into: &mut Batch<I, G>, caught: &mut Vec<Caught>) {
    crate::cell::sweep(self.rx(), into, caught);
  }

  /// Every item that was ever committed to the queue. It is final once a close has returned.
  pub(crate) fn total(&self) -> u64 {
    self.tx().snapshot().committed(Single)
  }

  /// Current snapshot of this stream's single-lane queue.
  pub(crate) fn snapshot(&self) -> fairlane::Snapshot<Single> {
    self.tx().snapshot()
  }
}

/// A handle on an open stream: what the table, the lists and an item's guard hold of it. Its clone
/// is a count. It is std's `Arc` under loom too, since the erased ports need it.
pub(crate) type Handle<Q, O, S, N, B = Straight> = Arc<Entry<Q, O, S, N, B>>;

/// Shared ready lists holding handles to entries of this shape.
type SharedLists<Q, O, S, N, B> = Arc<Lists<Handle<Q, O, S, N, B>, N>>;

/// One open stream: its queue, and its words. `Q` is its queue; `O`, what its items are filed under;
/// `S`, what it keeps of its state between two items; `B`, what stands between its queue and its
/// turns.
///
/// The lists hold entries, in their rows and as what each member picked, and an entry holds the
/// lists: a ring. Whoever ends the team breaks it: [`Lists::close`] empties the rows, and
/// [`Lists::leave`] and [`Lists::empty`] the seats.
pub(crate) struct Entry<Q, O, S, N: ArraySize, B = Straight> {
  id: StreamId,
  /// Its lane's index.
  lane: usize,
  queue: Q,
  lists: SharedLists<Q, O, S, N, B>,
  team: Weak<dyn Hears<O>>,
  /// Whether the table closed it, for a send, which takes no lock to read it. It is written in the
  /// hold that writes the words' own `closed`, and their cause.
  shut: AtomicBool,
  words: Mutex<Words<O, S, B>>,
}

/// A stream's words, under its entry's lock.
struct Words<O, S, B> {
  /// Whether it is first in its key's line: only then is it worked.
  first: bool,
  /// Its member, as the table publishes it.
  member: Option<Member>,
  /// Why no later item may join it, as the table publishes it.
  seal: Option<Seal>,
  /// Whether the table closed it: no later item of it is worked.
  closed: bool,
  room: Room<S>,
  /// What stands between its queue and its turns.
  between: B,
  /// How many of its items were committed, and not taken out of its queue.
  queued: usize,
  /// How many of its items were taken out of its queue.
  taken: u64,
  /// How many were admitted, and neither settled nor given back unsent.
  pending: usize,
  /// Whether an item was ever committed.
  started: bool,
  /// Every item that was ever committed: known once its queue's close has returned.
  total: Option<u64>,
  /// Its one place in the lists: its ticket, and whose rows it is in, where not the unassigned.
  listing: Option<(Ticket, Option<Member>)>,
  /// Its one place among the streams that ask for a member to prepare an item.
  asked: Option<Ticket>,
  /// What closed it.
  why: Option<Unanswered<Infallible>>,
  owes: Owes,
  /// Whether its close has run to its end.
  swept: bool,
  /// Whether the lists count it among the streams that keep the team from its end.
  counted: bool,
  /// Whether an item of it is with a member whose turn has not ended. Such a turn can still give
  /// the stream up after its last item was answered, so it holds the stream's fate.
  in_turn: bool,
  /// How many of its items' `settled` marks were told.
  told: u64,
  /// The first way that an item of a turn went unanswered.
  unanswered: Option<OutcomeKind>,
  /// Whether its last item was answered.
  whole: bool,
  /// The item that names its fate: its origin, its place, and whether it came to a turn. None
  /// before the first mark, and once the fate is out.
  last: Option<(O, Position, bool)>,
}

/// Where a stream's state is between two items.
enum Room<S> {
  /// It has none yet, or it was taken for good.
  Empty,
  /// It rests here.
  Resting(S),
  /// This member has it, or works the item that makes it.
  Out(Member),
}

/// Whether the drop of a closed stream's state is owed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owes {
  /// The table has not said yet.
  Unasked,
  /// Its member owes it, or whoever is free first.
  Owed,
  /// It was made, or nobody makes it. It is never owed again: the table's word that it is done may
  /// come, on another thread, before the word of an earlier answer that it is owed.
  Done,
}

impl<O, S, B: Between> Words<O, S, B> {
  /// Whether a member is to look at it: it has an item for a turn, or its state for its `finish`;
  /// or, once it is swept, a state to drop.
  fn wants(&self) -> bool {
    self.first
      && !matches!(self.room, Room::Out(_))
      && if self.closed {
        self.swept && self.owes == Owes::Owed
      } else {
        self.between.is_ready(self.queued) || self.unfinished()
      }
  }

  /// Whether it keeps a team that stops gracefully from its end: closed, until it is swept and its
  /// state is dropped; open, once its queue is closed, while an item of it is queued, stands between
  /// its queue and its turn, or is worked, and while its `finish` is owed.
  fn busy(&self) -> bool {
    if self.closed {
      !self.swept || self.owes == Owes::Owed
    } else {
      self.total.is_some()
        && (self.queued > 0
          || self.between.holds()
          || matches!(self.room, Room::Out(_))
          || self.unfinished())
    }
  }

  /// Whether its `finish` is owed: a graceful stop has closed its queue and counted it in, each of
  /// its items was worked, and its state rests here. The state goes with its `finish`, so no stream
  /// is finished twice; and a stream that has none worked no item.
  fn unfinished(&self) -> bool {
    !self.closed
      && self.total.is_some()
      && self.queued == 0
      && !self.between.holds()
      && matches!(self.room, Room::Resting(_))
  }
}

impl<O, S, B> Words<O, S, B> {
  /// Its fate, once every item that was ever committed had its mark told, and no turn of it is
  /// open. It is answered once alone, since it takes `last`: none where it is out already, or where
  /// the node below never heard of the stream.
  fn fate(&mut self) -> Option<Ending<O>> {
    if !self.closed || self.in_turn || self.total != Some(self.told) {
      return None;
    }
    let (origin, at, _) = self.last.take()?;
    let fate = if self.whole && self.unanswered.is_none() {
      Fate::Whole
    } else {
      let kind = self
        .unanswered
        .or(self.why.as_ref().map(Unanswered::kind))
        .unwrap_or(OutcomeKind::Displaced);
      Fate::GivenUp(kind)
    };
    Some(Ending { origin, at, fate })
  }

  /// Whether `me` has its state, or works the item that makes it.
  fn is_out_with(&self, me: Member) -> bool {
    matches!(self.room, Room::Out(member) if member == me)
  }

  /// The state that rests here, taken out for `me`; none where it has none yet.
  fn lend(&mut self, me: Member) -> Option<S> {
    match mem::replace(&mut self.room, Room::Out(me)) {
      Room::Resting(state) => Some(state),
      Room::Empty | Room::Out(_) => None,
    }
  }

  /// The state that rests here, taken out for good. One that is out stays out.
  fn clear(&mut self) -> Option<S> {
    match mem::replace(&mut self.room, Room::Empty) {
      Room::Resting(state) => Some(state),
      room @ (Room::Empty | Room::Out(_)) => {
        self.room = room;
        None
      }
    }
  }

  /// One item less is pending; `last`: it would have ended the stream. Whether the table must hear
  /// of it: of the last item, and wherever nothing is pending now of a stream that none will join,
  /// or of which nothing was ever committed. A closed stream's table has heard already.
  fn lower(&mut self, last: bool) -> bool {
    self.pending -= 1;
    !self.closed
      && (last || (self.pending == 0 && (self.seal == Some(Seal::Closing) || !self.started)))
  }
}

impl<O: Send + 'static, S, B> Words<O, S, B> {
  /// Owes the stream's fate, where this hold completed it: to `late`, inside the hold; or, where
  /// none is given, to `after`, whose runner has a clone of the downstream, and tells it. Whether
  /// the flusher is owed a wake.
  ///
  /// Late marks that are closed hand it back: the team has finished. It moves to what goes last, and
  /// nothing of a caller's is dropped in the hold.
  fn owe(&mut self, late: Option<&LateMarks<O>>, after: &mut After<O>) -> bool {
    let Some(ending) = self.fate() else {
      return false;
    };
    let Some(late) = late else {
      after.endings.push(ending);
      return false;
    };
    match late.push(Owed::Ended(ending)) {
      Ok(()) => true,
      Err(owed) => {
        after.spent.push(owed);
        false
      }
    }
  }
}

/// What a check-out answers. `Drop` and `Work` bring the stream's state: none where it has none yet.
pub(crate) enum Checked<S> {
  /// The ticket is not the stream's listing any more: nothing was read or written.
  Stale,
  /// There is nothing for this member here.
  Skip,
  /// The stream is closed: its state is this member's to drop.
  Drop(Option<S>),
  /// One item of the stream is this member's to pop, and to work.
  Work(Option<S>),
  /// The team stops gracefully, and each item of the stream was worked: its state is this member's
  /// for the stream's `finish`, and then to drop.
  Finish(S),
}

/// What a check-in answers.
#[must_use = "a closed stream obliges its member"]
pub(crate) enum CheckedIn<O, S> {
  /// The stream is open, and its state rests in it again.
  Open(Wakes),
  /// The stream is closed. Its member tells the fate, where one came; then drops the state, where
  /// it brought one; and then tells the table that the state is dropped, whether it had one or not:
  /// else the key's next stream waits for ever.
  Closed {
    /// The state it brought.
    rests: Option<S>,
    /// The stream's fate, where the end of this turn completed it.
    ending: Option<Ending<O>>,
  },
}

impl<Q, O, S, N: ArraySize, B: Between> Entry<Q, O, S, N, B> {
  /// The entry of the stream that `opening` opens in `lane`, over `queue`, which holds nothing, with
  /// what `plan` puts between that queue and its turns. The table's lock is held. The lane is one of
  /// the lists' rows: whoever opens has refused any other.
  pub(crate) fn new(
    opening: Opening,
    lane: usize,
    queue: Q,
    plan: B::Plan,
    lists: SharedLists<Q, O, S, N, B>,
    team: Weak<dyn Hears<O>>,
  ) -> Handle<Q, O, S, N, B> {
    debug_assert!(lane < N::USIZE, "a stream's lane is one of the lists' rows");
    Arc::new(Self {
      id: opening.id,
      lane,
      queue,
      lists,
      team,
      shut: AtomicBool::new(false),
      words: Mutex::new(Words {
        first: !opening.waits,
        member: opening.member,
        seal: None,
        closed: false,
        room: Room::Empty,
        between: B::open(plan, !opening.waits),
        queued: 0,
        taken: 0,
        pending: 0,
        started: false,
        total: None,
        listing: None,
        asked: None,
        why: None,
        owes: Owes::Unasked,
        swept: false,
        counted: false,
        in_turn: false,
        told: 0,
        unanswered: None,
        whole: false,
        last: None,
      }),
    })
  }

  /// The stream's id.
  pub(crate) const fn id(&self) -> StreamId {
    self.id
  }

  /// Its lane's index.
  pub(crate) const fn lane(&self) -> usize {
    self.lane
  }

  /// The stream's queue.
  pub(crate) const fn queue(&self) -> &Q {
    &self.queue
  }

  /// The team's stream table, where it still lives.
  pub(crate) fn team(&self) -> Option<Arc<dyn Hears<O>>> {
    self.team.upgrade()
  }

  /// The last line of every door that answers wakes, in the same hold: the stream is listed where
  /// it has work and is not listed yet; it asks for a member where an item is to be prepared and it
  /// does not ask yet; and it is counted. [`close_with`](Self::close_with) counts alone.
  fn publish(self: &Arc<Self>, words: &mut Words<O, S, B>, wakes: &mut Wakes) {
    if words.listing.is_none() && words.wants() {
      words.listing = self
        .lists
        .push(self.lane, self, words.member, wakes)
        .map(|ticket| (ticket, words.member));
    }
    if words.asked.is_none() && !words.closed && words.between.asks(words.queued) {
      words.asked = self.lists.ask(self.lane, self, wakes);
    }
    self.count(words, wakes);
  }

  /// The lists count the stream exactly while it is busy.
  fn count(&self, words: &mut Words<O, S, B>, wakes: &mut Wakes) {
    let busy = words.busy();
    if busy != words.counted {
      words.counted = busy;
      self.lists.count(busy, wakes);
    }
  }

  /// The stream's listing is taken back, where it has one. A member that picked it already finds
  /// its ticket worth nothing.
  fn unlist(&self, words: &mut Words<O, S, B>) {
    if let Some((ticket, to)) = words.listing.take() {
      self.lists.take_back(self.lane, ticket, to);
    }
  }

  /// The stream is first in its key's line now.
  pub(crate) fn promote(self: &Arc<Self>) -> Wakes {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    words.first = true;
    words.between.promoted();
    self.publish(&mut words, &mut wakes);
    wakes
  }

  /// The stream is listed again, where it has work: the table took its listing back.
  pub(crate) fn relist(self: &Arc<Self>) -> Wakes {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    self.publish(&mut words, &mut wakes);
    wakes
  }

  /// An item was committed to the stream's queue. Where the queue is closed and counted in, its
  /// total holds this item already.
  pub(crate) fn committed(self: &Arc<Self>) -> Wakes {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    words.started = true;
    if words.total.is_none() {
      words.queued += 1;
    }
    words.between.offered();
    self.publish(&mut words, &mut wakes);
    wakes
  }

  /// `me` takes what the listing `ticket`, which it picked, was made for: an item, the stream's
  /// `finish`, or the drop of a closed stream's state. The state comes out to it; and `begin` takes
  /// the item out, in the same hold, from where the stream keeps it.
  ///
  /// A ticket that is not the stream's listing any more changes nothing: the stream was closed,
  /// handed off, or listed again since.
  fn take_out(
    self: &Arc<Self>,
    me: Member,
    ticket: Ticket,
    begin: impl FnOnce(&mut Words<O, S, B>),
  ) -> (Checked<S>, Wakes) {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    if !matches!(words.listing, Some((listed, _)) if listed == ticket) {
      return (Checked::Stale, wakes);
    }
    words.listing = None;
    let is_out = matches!(words.room, Room::Out(_));
    let checked = if words.closed {
      if words.owes == Owes::Owed && !is_out && words.member.is_none_or(|member| member == me) {
        Checked::Drop(words.lend(me))
      } else {
        Checked::Skip
      }
    } else if words.member == Some(me) && !is_out && words.between.is_ready(words.queued) {
      begin(&mut words);
      words.in_turn = true;
      Checked::Work(words.lend(me))
    } else if words.member == Some(me) && words.unfinished() {
      // It holds the stream's fate until its check-in, as a turn does.
      words.in_turn = true;
      words.lend(me).map_or(Checked::Skip, Checked::Finish)
    } else {
      Checked::Skip
    };
    self.publish(&mut words, &mut wakes);
    (checked, wakes)
  }

  /// The boundary of `me`'s turn, or of its drop of the state: it brings `state` back, where it has
  /// one. `gave_up`: the turn gave the stream up.
  ///
  /// An open stream takes the state back. A closed one hands it back, and obliges `me`, as
  /// [`CheckedIn::Closed`] says. So does a stream that `me` has no state of: nothing changes there.
  pub(crate) fn check_in(
    self: &Arc<Self>,
    me: Member,
    state: Option<S>,
    gave_up: bool,
  ) -> CheckedIn<O, S> {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    if !words.is_out_with(me) {
      return CheckedIn::Closed {
        rests: state,
        ending: None,
      };
    }
    words.in_turn = false;
    words.between.advanced();
    if gave_up && words.unanswered.is_none() {
      words.unanswered = Some(OutcomeKind::Displaced);
    }
    if words.closed {
      // The room stays out: nobody is to look for a state here again.
      let ending = words.fate();
      self.publish(&mut words, &mut wakes);
      debug_assert!(
        wakes.is_none(),
        "the end of a closed stream's turn owes no wake"
      );
      return CheckedIn::Closed {
        rests: state,
        ending,
      };
    }
    words.room = state.map_or(Room::Empty, Room::Resting);
    self.publish(&mut words, &mut wakes);
    CheckedIn::Open(wakes)
  }

  /// `me` has left, and picked this stream last; the table was told. Where its state was out with
  /// `me`, the turn is over, and the fate comes where that completes it. A stream that `me` had only
  /// picked is listed again.
  #[must_use = "its fate is told, and its wakes are owed"]
  pub(crate) fn departed(self: &Arc<Self>, me: Member) -> (Option<Ending<O>>, Wakes) {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    let ending = if words.is_out_with(me) {
      words.in_turn = false;
      words.fate()
    } else {
      None
    };
    self.publish(&mut words, &mut wakes);
    (ending, wakes)
  }

  /// What `me`, which has left its seat, had of this stream, which it picked last under `ticket`:
  /// its state, or an item of it to prepare. The table's lock is held. That ticket is worth nothing
  /// from then on; where it was the stream's ask, [`departed`](Self::departed) asks again.
  pub(crate) fn hold_of(&self, me: Member, ticket: Ticket) -> Option<Hold> {
    let mut words = lock(&self.words);
    if matches!(words.listing, Some((listed, _)) if listed == ticket) {
      words.listing = None;
    }
    if words.asked == Some(ticket) {
      words.asked = None;
    }
    if words.is_out_with(me) {
      Some(Hold::State(self.id))
    } else if words.between.is_with(me) {
      Some(Hold::Item(self.id))
    } else {
      None
    }
  }

  /// The item at `at` is about to be settled as `kind`; `counts`: it came to a turn. Where the table
  /// must hear of it: whether the item ends the stream, and in whose turn, where in one.
  pub(crate) fn settles(
    &self,
    at: Position,
    kind: OutcomeKind,
    counts: bool,
  ) -> Option<(bool, Option<Member>)> {
    let mut words = lock(&self.words);
    if counts {
      if kind != OutcomeKind::Answered && words.unanswered.is_none() {
        words.unanswered = Some(kind);
      }
      if at.last && kind == OutcomeKind::Answered {
        words.whole = true;
      }
    }
    let last = words.between.ends(at);
    words.lower(last).then(|| match words.room {
      Room::Out(member) => (last, Some(member)),
      Room::Empty | Room::Resting(_) => (last, None),
    })
  }

  /// How many of its items are prepared, and wait for their turn.
  pub(crate) fn prepared(&self) -> usize {
    lock(&self.words).between.prepared()
  }

  /// A reserve, or a permit, went unsent; `ending`: it would have ended the stream. Whether the
  /// table must hear of it.
  #[must_use = "the table must hear of it, where this says so"]
  pub(crate) fn unsent(&self, ending: bool) -> bool {
    lock(&self.words).lower(ending)
  }

  /// Whether the table closed the stream: one load, and no lock. Its queue may still be open:
  /// whoever closes that does so behind the table's lock, and another caller may have been refused
  /// by the table meanwhile.
  pub(crate) fn is_closed(&self) -> bool {
    self.shut.load(Ordering::Acquire)
  }

  /// What closed the stream: what an item that comes to it from then on is refused with.
  pub(crate) fn refusal(&self) -> Option<Unanswered<Infallible>> {
    lock(&self.words).why.clone()
  }

  /// The first step of the stream's close, once the table has closed it, and said by `state` who
  /// drops its state. Where nobody does, the state that rests is answered: it goes with what the
  /// close lets go, after the wakes. `why` is the cause where the table named none before.
  ///
  /// It counts, and lists nothing. A drop that is owed is looked for once the close has run, and a
  /// second close of a stream that was swept can end the drop that the first one left owed: where
  /// that stream was the last to keep a stopping team, the lists end here.
  #[must_use = "its wakes are owed, and the state that rests is let go last"]
  pub(crate) fn close_with(
    &self,
    why: Unanswered<Infallible>,
    state: Dropper,
  ) -> (Option<S>, Wakes) {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    if words.why.is_none() {
      words.why = Some(why);
    }
    let rests = match state {
      Dropper::Member(_) | Dropper::Anyone => {
        if words.owes == Owes::Unasked {
          words.owes = Owes::Owed;
        }
        None
      }
      Dropper::Nobody | Dropper::Sweep => {
        words.owes = Owes::Done;
        words.clear()
      }
    };
    self.count(&mut words, &mut wakes);
    (rests, wakes)
  }

  /// The second step of the stream's close, behind its queue's own: what rests between that queue
  /// and the turns comes out, in the stream's order, ahead of what the queue still holds. Each item
  /// goes into `into`, and what its `prepare` made into `spent`. An item in a member's hands stays
  /// with that member, which brings it back to a closed stream.
  ///
  /// From here on nothing is taken in, and whoever is refused reads the cause that the table's
  /// close wrote.
  pub(crate) fn lift<I, G: Claim<Origin = O>>(&self, into: &mut Vec<Kept<I, G>>, spent: &mut Spent)
  where
    B: Lifts<I, G>,
  {
    let mut words = lock(&self.words);
    let why = words.why.clone();
    debug_assert!(why.is_some(), "a close says its cause before it lifts");
    words
      .between
      .lift(why.unwrap_or(Unanswered::Dropped), into, spent);
  }

  /// Whether nothing of the open stream is left to do, and it has no state: a graceful stop closed
  /// its queue and counted it in, and each item that it took was worked. A stream that has its state
  /// yet owes its `finish`. Once this is so, it stays so.
  pub(crate) fn is_spent(&self) -> bool {
    let words = lock(&self.words);
    !words.closed
      && words.total.is_some()
      && words.queued == 0
      && !words.between.holds()
      && matches!(words.room, Room::Empty)
  }

  /// The stream's close has run: what its queue held is settled, or handed over. Whoever drops its
  /// state may look for it from now on.
  pub(crate) fn swept(self: &Arc<Self>) -> Wakes {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    words.swept = true;
    self.publish(&mut words, &mut wakes);
    wakes
  }
}

// Where nothing stands between: a stream with a window has a take and a front in the place of this.
impl<Q, O, S, N: ArraySize> Entry<Q, O, S, N> {
  /// `me` takes what the listing `ticket`, which it picked, was made for: an item, the stream's
  /// `finish`, or the drop of a closed stream's state. The state comes out to it; and, with
  /// [`Checked::Work`], the ordinal of the item that it is to pop.
  ///
  /// The queue has a lock of its own. Whoever closes the stream behind this check-out drains the
  /// queue while the member pops: what the member pops then may be a later item, and is not its.
  ///
  /// A ticket that is not the stream's listing any more changes nothing: the stream was closed,
  /// handed off, or listed again since.
  pub(crate) fn check_out(
    self: &Arc<Self>,
    me: Member,
    ticket: Ticket,
  ) -> (Checked<S>, Option<u64>, Wakes) {
    let mut ordinal = None;
    let (checked, wakes) = self.take_out(me, ticket, |words| {
      words.queued -= 1;
      ordinal = Some(words.taken);
      words.taken += 1;
    });
    (checked, ordinal, wakes)
  }
}

impl<Q, O: Send + 'static, S, N: ArraySize, B: Between> Entry<Q, O, S, N, B> {
  /// The stream's queue is closed, and took `total` items in its life. Of an open stream, which a
  /// graceful stop closes the queue of, what is queued is what was never taken out of it: an item
  /// that was committed, and is not counted yet, is in it.
  ///
  /// Where this completes the stream's fate, it is owed in this hold: to `late`, where a caller's
  /// thread counts; else to `after`. It answers whether the flusher is owed a wake.
  #[must_use = "the flusher's wake, and the others, are owed"]
  pub(crate) fn counted_in(
    self: &Arc<Self>,
    total: u64,
    late: Option<&LateMarks<O>>,
    after: &mut After<O>,
  ) -> (bool, Wakes) {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    words.total = Some(total);
    words.started |= total > 0;
    if !words.closed {
      // A queue's depth is a `usize`, so what it still holds is one too.
      words.queued = usize::try_from(total.saturating_sub(words.taken)).unwrap_or(usize::MAX);
      if words.queued > 0 {
        words.between.offered();
      }
    }
    let owes = words.owe(late, after);
    self.publish(&mut words, &mut wakes);
    #[cfg(all(test, not(loom)))]
    tests::counting_in();
    (owes, wakes)
  }

  /// The stream left the table: its state was dropped, or nobody drops it. Whoever that drop was
  /// listed for may have left with it, so its listing is taken back. No sweep finds the stream from
  /// now on, so a fate that is complete, and that nobody took, is owed here, as
  /// [`counted_in`](Self::counted_in) owes one: that of a stream which a graceful stop counted in
  /// while it was open. It answers whether the flusher is owed a wake.
  #[must_use = "the flusher's wake, and the others, are owed"]
  pub(crate) fn gone(
    self: &Arc<Self>,
    late: Option<&LateMarks<O>>,
    after: &mut After<O>,
  ) -> (bool, Wakes) {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    self.unlist(&mut words);
    words.owes = Owes::Done;
    let owes = words.owe(late, after);
    self.publish(&mut words, &mut wakes);
    (owes, wakes)
  }
}

impl<Q, O, S, N: ArraySize, B: Between> Cells for Handle<Q, O, S, N, B> {
  fn admit(&self, _: &Locked) {
    lock(&self.words).pending += 1;
  }

  fn seal(&self, _: &Locked, seal: Option<Seal>) {
    lock(&self.words).seal = seal;
  }

  fn is_drained(&self, _: &Locked) -> bool {
    lock(&self.words).pending == 0
  }

  fn has_started(&self, _: &Locked) -> bool {
    lock(&self.words).started
  }

  fn close(&self, _: &Locked, why: &Unanswered<Infallible>) {
    let mut wakes = Wakes::none();
    let mut words = lock(&self.words);
    words.closed = true;
    if words.why.is_none() {
      words.why = Some(why.clone());
    }
    self.shut.store(true, Ordering::Release);
    self.unlist(&mut words);
    if let Some(ticket) = words.asked.take() {
      self.lists.take_back_ask(self.lane, ticket);
    }
    // It counts from now on until its close has run: a count that rises, and a listing that leaves,
    // wake nobody.
    self.count(&mut words, &mut wakes);
    debug_assert!(wakes.is_none(), "a stream's close owes no wake");
  }

  fn set_member(&self, _: &Locked, member: Option<Member>) {
    let mut words = lock(&self.words);
    if words.member == member {
      return;
    }
    // A listing among the unassigned stays its new member's to spend: that member picked it.
    if words.member.is_some() {
      self.unlist(&mut words);
    }
    words.member = member;
  }

  fn hand_off(&self, _: &Locked, from: Member) -> bool {
    let mut words = lock(&self.words);
    if words.member != Some(from) || matches!(words.room, Room::Out(_)) {
      return false;
    }
    self.unlist(&mut words);
    words.member = None;
    true
  }

  fn is_ready(&self, _: &Locked) -> bool {
    let words = lock(&self.words);
    words.between.is_ready(words.queued) || words.unfinished()
  }
}

impl<Q: Send + Sync, O: Send, S: Send, N: ArraySize, B: Between> Streamed<O>
  for Entry<Q, O, S, N, B>
{
  fn settling(
    &self,
    at: Position,
    kind: OutcomeKind,
    counts: bool,
    caught: &mut Vec<Caught>,
  ) -> After<O> {
    let Some((last, by)) = self.settles(at, kind, counts) else {
      return After::default();
    };
    // A team whose table is gone has nobody to tell.
    match self.team.upgrade() {
      Some(team) => team.settled(self.id, last, by, caught),
      None => After::default(),
    }
  }

  fn told(&self, origin: O, at: Position, counts: bool) -> (Option<O>, Option<Ending<O>>) {
    let mut words = lock(&self.words);
    words.told += 1;
    // The item that names the fate: of those that came to a turn, the one of the greatest ordinal;
    // where none did, whichever was told first.
    let names = match &words.last {
      None => true,
      Some((_, held, held_counts)) => counts && (!held_counts || held.ordinal < at.ordinal),
    };
    let goes = if names {
      words
        .last
        .replace((origin, at, counts))
        .map(|(origin, ..)| origin)
    } else {
      Some(origin)
    };
    (goes, words.fate())
  }
}

impl<Q, O, S, N: ArraySize, B> Drop for Entry<Q, O, S, N, B> {
  /// Never unwinds: the state that rests here, and the origin kept for its fate, go under a catch
  /// each, with nobody to tell. Nothing stands between the queue and the turns by now. Nobody shares
  /// the words, so they are read with no lock.
  fn drop(&mut self) {
    let words = self.words.get_mut().unwrap_or_else(PoisonError::into_inner);
    if let Some(state) = words.clear() {
      discard(state);
    }
    if let Some((origin, ..)) = words.last.take() {
      discard(origin);
    }
  }
}

#[cfg(test)]
impl<Q, O, S, N: ArraySize, B: Between> Entry<Q, O, S, N, B> {
  /// Its one place among the streams that ask for a member to prepare an item.
  pub(crate) fn asked(&self) -> Option<Ticket> {
    lock(&self.words).asked
  }

  /// Its one place in the lists: its ticket, and whose rows it was listed in.
  pub(crate) fn listing(&self) -> Option<(Ticket, Option<Member>)> {
    lock(&self.words).listing
  }

  /// How many of its items were committed: its queue's total, for a stream with no channel.
  pub(crate) fn commits(&self) -> u64 {
    let words = lock(&self.words);
    let counted = u64::try_from(words.queued).map(|queued| words.taken + queued);
    words
      .total
      .unwrap_or_else(|| counted.expect("a count of items fits"))
  }

  /// How many of its items were committed, and not taken.
  pub(crate) fn queued(&self) -> usize {
    lock(&self.words).queued
  }

  /// Whether a state rests in it.
  pub(crate) fn holds_a_state(&self) -> bool {
    matches!(lock(&self.words).room, Room::Resting(_))
  }

  /// What `read` makes of the state that rests in it, where one does. It runs under the words' lock.
  pub(crate) fn reads_its_state<R>(&self, read: impl FnOnce(Option<&S>) -> R) -> R {
    match &lock(&self.words).room {
      Room::Resting(state) => read(Some(state)),
      Room::Empty | Room::Out(_) => read(None),
    }
  }

  /// Whether a member is to look at it, for an item or for the drop of its state.
  pub(crate) fn wants_a_member(&self) -> bool {
    lock(&self.words).wants()
  }

  /// Whether it keeps a team that stops gracefully from its end.
  pub(crate) fn is_busy(&self) -> bool {
    lock(&self.words).busy()
  }
}

#[cfg(all(test, not(loom)))]
pub(crate) mod tests;
