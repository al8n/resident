//! The team's flusher: one clone of the downstream, which flushes what the members' sends and
//! marks made ready below, and tells each `settled` mark that the team owes, settling first each
//! claim that a late lend handed to the team. Its cell, which the driver fills, advances and
//! closes; the team's flusher waker, with its flag and its last word; one round of a flush; the act
//! that makes the flusher's first clone; the wrapper around a flusher's task; and its exit guard.
//!
//! No lock of the crate's own is held while a waker is woken, cloned or dropped, or while any code
//! of a caller's runs.

use core::{
  any::Any,
  future::{Future, poll_fn},
  marker::PhantomData,
  mem,
  panic::AssertUnwindSafe,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{panic::catch_unwind, sync::PoisonError, task::Wake};

use agnostic_lite::{AsyncSpawner, RuntimeLite};
use futures_channel::mpsc::UnboundedSender;

use crate::{
  CallbackKind, CallbackPanic, Claim, Downstream, Event, Observer,
  acts::{self, Acts},
  after::Spent,
  catch::{Caught, discard, dispose, let_go},
  cell::{LateMarks, Owed, clone_waker},
  claim::{LateLends, Lend},
  driver::{FlusherDropGuard, drop_on_the_pool, send_end},
  event::tell_keeping,
  fact::Fact,
  heartbeat::{Run, RunWord},
  held::Held,
  park::{self, Pinned},
  record::Record,
  sync::{Arc, AtomicBool, Mutex, Ordering, lock},
};

/// The flusher's cell: one lock around the flusher's clone of the downstream, and the generation of
/// the flusher that stands. Only the driver fills it, advances it and closes it; a flusher takes
/// the clone out for one round, and puts it back. A round also takes the team's flusher flag under
/// this lock, and only while its own generation stands there: [`Flusher::take_flag`].
pub(crate) struct FlusherCell<D> {
  state: Mutex<Flushing<D>>,
}

/// A flusher's cell's state.
struct Flushing<D> {
  /// The generation of the flusher that stands: `None` before the first.
  standing: Option<u64>,
  /// Where the clone is.
  clone: Holding<D>,
}

/// Where a flusher's cell's clone is.
enum Holding<D> {
  /// No clone was put here yet.
  Never,
  /// The clone rests here.
  Resting(D),
  /// The clone is out with a flusher, for one round.
  Out,
  /// Closed: the team has finished, and no clone rests here again.
  Closed,
}

/// What a flusher's take answers.
pub(crate) enum FlusherTaken<D> {
  /// The clone, which is out with this flusher now.
  Held(D),
  /// The clone is out with another flusher.
  Out,
  /// No clone was put here yet.
  Never,
  /// A later generation than the taker's stands.
  Replaced,
  /// The cell is closed.
  Closed,
}

/// What a flusher's put answers.
pub(crate) enum FlusherPut<D> {
  /// The clone rests, and the flusher that brought it still stands.
  Rested,
  /// The clone rests, for the later generation that stands.
  Replaced,
  /// The clone is handed back: the cell is closed.
  Back(D),
}

impl<D> FlusherCell<D> {
  /// A cell that was never filled, before the first generation.
  pub(crate) fn new() -> Self {
    Self {
      state: Mutex::new(Flushing {
        standing: None,
        clone: Holding::Never,
      }),
    }
  }

  /// The generation that stands moves on, by one checked step, from none to 0. Answers the one
  /// that stands now: `None` where the one that stood was the last, which then stands still.
  fn advance(&self) -> Option<u64> {
    let mut state = lock(&self.state);
    let next = match state.standing {
      None => Some(0),
      Some(standing) => standing.checked_add(1),
    };
    if let Some(next) = next {
      state.standing = Some(next);
    }
    next
  }

  /// The generation that stands, where one does.
  pub(crate) fn standing(&self) -> Option<u64> {
    lock(&self.state).standing
  }

  /// Whether the cell is closed: a round whose clone is out reads it after a caller's code ran,
  /// before its next call of the downstream.
  pub(crate) fn is_closed(&self) -> bool {
    matches!(lock(&self.state).clone, Holding::Closed)
  }

  /// Whether no clone was put here yet.
  pub(crate) fn is_never_filled(&self) -> bool {
    matches!(lock(&self.state).clone, Holding::Never)
  }

  /// Whether a clone currently rests in this cell.
  #[cfg(test)]
  pub(crate) fn has_clone(&self) -> bool {
    matches!(lock(&self.state).clone, Holding::Resting(_))
  }

  /// The driver's: `clone` rests here, where no clone was put here yet. A cell that holds one, or
  /// is closed, hands it back.
  pub(crate) fn fill(&self, clone: D) -> Result<(), D> {
    let mut state = lock(&self.state);
    if !matches!(state.clone, Holding::Never) {
      return Err(clone);
    }
    state.clone = Holding::Resting(clone);
    Ok(())
  }

  /// The clone, out with the flusher of `generation` for one round. Where it is not there to be
  /// taken, the answer says why; a closed cell answers so first, and a later generation next.
  pub(crate) fn take(&self, generation: u64) -> FlusherTaken<D> {
    let mut state = lock(&self.state);
    if matches!(state.clone, Holding::Closed) {
      return FlusherTaken::Closed;
    }
    if state.standing != Some(generation) {
      return FlusherTaken::Replaced;
    }
    match mem::replace(&mut state.clone, Holding::Out) {
      Holding::Resting(clone) => FlusherTaken::Held(clone),
      Holding::Out => FlusherTaken::Out,
      Holding::Never => {
        state.clone = Holding::Never;
        FlusherTaken::Never
      }
      Holding::Closed => {
        state.clone = Holding::Closed;
        FlusherTaken::Closed
      }
    }
  }

  /// The clone comes back from the round of the flusher of `generation`: it rests, also where a
  /// later generation stands, and the answer says so. A closed cell hands it back; so does one
  /// whose clone is not out, its caller's defect.
  pub(crate) fn put(&self, generation: u64, clone: D) -> FlusherPut<D> {
    let mut state = lock(&self.state);
    if !matches!(state.clone, Holding::Out) {
      let closed = matches!(state.clone, Holding::Closed);
      drop(state);
      debug_assert!(
        closed,
        "a flusher's clone comes back only to the cell it was taken out of"
      );
      return FlusherPut::Back(clone);
    }
    state.clone = Holding::Resting(clone);
    if state.standing == Some(generation) {
      FlusherPut::Rested
    } else {
      FlusherPut::Replaced
    }
  }

  /// The driver's, at the finish: the cell closes, and answers the clone that rested here, its
  /// caller's to let go. A clone that is out comes back to the closed cell, and is handed back.
  pub(crate) fn close(&self) -> Option<D> {
    let was = mem::replace(&mut lock(&self.state).clone, Holding::Closed);
    match was {
      Holding::Resting(clone) => Some(clone),
      Holding::Never | Holding::Out | Holding::Closed => None,
    }
  }
}

impl<D> Default for FlusherCell<D> {
  fn default() -> Self {
    Self::new()
  }
}

impl<D> Drop for FlusherCell<D> {
  /// Never unwinds: a clone that still rests here is let go under a catch, with nobody to tell.
  /// Nobody shares the cell by now, so its state is read with no lock.
  fn drop(&mut self) {
    let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
    if let Holding::Resting(clone) = mem::replace(&mut state.clone, Holding::Closed) {
      discard(clone);
    }
  }
}

/// What the team's flusher waker sets and wakes: the flag, the word that the next flush is the
/// last, and the place of the flusher that stands, tagged with its generation, which holds that
/// generation's own run word and the runtime's waker of its last poll. Called, it sets the flag,
/// then the woken mark of the generation that stands, and then wakes the waker in that place.
/// Every ordering of the flag and of the last word is `SeqCst`.
///
/// Each generation of the flusher has its own run word, which [`Flusher::advance`] puts in the
/// place: a replaced flusher that is polled once more enters and leaves only its own word, which no
/// sample reads, and never the word of the generation that replaced it.
pub(crate) struct FlusherWords {
  flag: AtomicBool,
  last: AtomicBool,
  place: Mutex<Place>,
}

/// The place of the flusher that stands.
struct Place {
  /// The generation that stands: a flusher's poll puts its waker here only where it is its own.
  standing: Option<u64>,
  /// The run word of the generation that stands.
  run: std::sync::Arc<RunWord>,
  /// The runtime's waker of that flusher's last poll, held so that its last drop, with the team's
  /// words, never unwinds.
  waker: Held<Waker>,
}

impl FlusherWords {
  fn new() -> Self {
    Self {
      flag: AtomicBool::new(false),
      last: AtomicBool::new(false),
      place: Mutex::new(Place {
        standing: None,
        run: std::sync::Arc::new(RunWord::new()),
        waker: Held::empty(),
      }),
    }
  }

  /// The raise: the flag first, then the woken mark of the generation that stands, under the
  /// place's lock; then the waker of that flusher is taken out under the same lock, and woken by
  /// value after it.
  ///
  /// The flag is set by a swap, as it is taken by one: every write of the flag reads the write
  /// before it, so its writes stand in one order, the one each round's take reads. A model checker
  /// that orders a plain store only by what its thread has seen, as loom does, could otherwise
  /// read a take that came before a raise as one that came after it.
  fn raise(&self) {
    let _ = self.flag.swap(true, Ordering::SeqCst);
    let waker = {
      let mut place = lock(&self.place);
      place.run.wake();
      place.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// The raise, as [`raise`](Self::raise) makes it, where a panic of the runtime's waker must not
  /// unwind its caller: what that wake panicked with goes into `caught`, as a `Waker`. The flag and
  /// the woken mark are set before the wake, and no lock is held by then.
  fn raise_caught(&self, caught: &mut Vec<Caught>) {
    // The closure raises the words alone: the wake that may panic runs once their lock is let go.
    if let Err(payload) = catch_unwind(AssertUnwindSafe(|| self.raise())) {
      caught.push(Caught::new(CallbackKind::Waker, payload));
    }
  }

  /// What the run word of the generation that stands reads.
  pub(crate) fn standing_run(&self) -> Run {
    lock(&self.place).run.read()
  }

  pub(crate) fn is_raised(&self) -> bool {
    self.flag.load(Ordering::SeqCst)
  }

  /// One swap that clears the flag: answers whether it was raised. A round takes the flag only
  /// through [`Flusher::take_flag`], under the cell's lock, while its generation stands.
  pub(crate) fn take_flag(&self) -> bool {
    self.flag.swap(false, Ordering::SeqCst)
  }

  /// A poll of the flusher of `generation` begins: `runtime`, the waker its runtime polled it with,
  /// is cloned FIRST, with no lock held, under a catch; then ONE hold of the place's lock reads
  /// whether that generation stands. Where it does, the waker in the place stays where `will_wake`
  /// reads it as the same one, and else the clone takes its place; and the generation's own run
  /// word is answered. Whichever waker goes is let go once the lock is let go, under a catch, and
  /// what its drop panicked with is disposed of. A clone that panics leaves the place as it was,
  /// and its panic is answered. It costs one clone of the runtime's waker at every poll, as a
  /// member's [`attend`](crate::park::MemberWaker::attend) does.
  pub(crate) fn attend(
    &self,
    generation: u64,
    runtime: &Waker,
  ) -> Result<Option<std::sync::Arc<RunWord>>, Box<dyn Any + Send>> {
    // The closure clones the runtime's waker alone, and touches nothing of the crate's.
    let fresh = catch_unwind(AssertUnwindSafe(|| clone_waker(runtime)))?;
    let (own, gone) = {
      let mut place = lock(&self.place);
      if place.standing == Some(generation) {
        let own = std::sync::Arc::clone(&place.run);
        let gone = match place.waker.get() {
          Some(kept) if kept.will_wake(runtime) => Some(fresh),
          _ => place.waker.replace(fresh),
        };
        (Some(own), gone)
      } else {
        (None, Some(fresh))
      }
    };
    if let Some(gone) = gone {
      discard(gone);
    }
    Ok(own)
  }
}

/// A wake of the flusher, through [`raise`](FlusherWords::raise). The crate's own raises, on its
/// driver's paths and its members', are made under a catch. A wake that a node below keeps from
/// its `poll_flush`, and makes on its own thread after the crate's poll has returned, runs the
/// runtime's waker inside that caller's own call: a panic of it goes to that caller, as a panic of
/// any runtime's code in a call that the caller makes does.
///
/// The team's words are whole either way. The flag is set first, then the woken mark of the
/// generation that stands; no lock of the crate's is held while the wake is handed on, since the
/// runtime's waker is taken out under the place's lock, and woken after it is let go; and the place
/// is left empty, for the next poll's waker, whether the runtime's wake returns or panics.
impl Wake for FlusherWords {
  fn wake(self: std::sync::Arc<Self>) {
    self.raise();
  }

  fn wake_by_ref(self: &std::sync::Arc<Self>) {
    self.raise();
  }
}

/// The team's flusher, as the driver and each flusher's task reach it: its cell, and the team's
/// flusher waker over its words.
pub(crate) struct Flusher<D> {
  cell: FlusherCell<D>,
  words: std::sync::Arc<FlusherWords>,
  waker: Waker,
  /// A law's hook, which a round runs just before its take.
  #[cfg(all(test, not(loom)))]
  before_take: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl<D> Flusher<D> {
  /// A flusher whose cell was never filled, before its first generation, and whose flag is clear.
  pub(crate) fn new() -> Self {
    let words = std::sync::Arc::new(FlusherWords::new());
    let waker = Waker::from(std::sync::Arc::clone(&words));
    Self {
      cell: FlusherCell::new(),
      words,
      waker,
      #[cfg(all(test, not(loom)))]
      before_take: std::sync::Mutex::new(None),
    }
  }

  pub(crate) const fn cell(&self) -> &FlusherCell<D> {
    &self.cell
  }

  #[cfg(test)]
  pub(crate) fn words(&self) -> &FlusherWords {
    &self.words
  }

  /// The team's words, shared: what a flusher's task is wrapped over.
  pub(crate) fn shared(&self) -> std::sync::Arc<FlusherWords> {
    std::sync::Arc::clone(&self.words)
  }

  /// The team's flusher waker: each member raises the flusher through a clone of it, and each
  /// round's poll of `poll_flush` is made with it.
  pub(crate) const fn waker(&self) -> &Waker {
    &self.waker
  }

  /// The driver's `Flush`: where `last`, the last word is set FIRST, and then the flusher is
  /// raised. A raise before the word would let a round take the raise, read the word clear, flush
  /// and rest, and the last flush would never be done. What the runtime's waker panicked with goes
  /// into `caught`, as a `Waker`.
  pub(crate) fn flush(&self, last: bool, caught: &mut Vec<Caught>) {
    if last {
      self.words.last.store(true, Ordering::SeqCst);
    }
    self.words.raise_caught(caught);
  }

  /// The driver's `SpawnFlusher`: the cell's generation moves on; the place is emptied, tagged with
  /// that generation, and given a run word of that generation's own, made before the lock; and then
  /// the flusher is raised, so that the first round of every flusher runs, whatever its predecessor
  /// spent. Answers the generation that stands now: `None` where the one that stood was the last,
  /// and nothing changes. The runtime's waker of the flusher that stood is let go after the raise,
  /// under a catch: its drop is the runtime's code, which may wait for what that round tells. What
  /// its drop, or the raise's wake, panicked with goes into `caught`, as a `Waker`.
  ///
  /// A round takes the flag only under the cell's lock, while its generation stands
  /// ([`take_flag`](Self::take_flag)). So every take of the flusher that this advance replaces
  /// comes before the cell's step, and every raise after that step, this one first, is left for
  /// the flusher that stands now.
  pub(crate) fn advance(&self, caught: &mut Vec<Caught>) -> Option<u64> {
    let standing = self.cell.advance()?;
    let fresh = std::sync::Arc::new(RunWord::new());
    let (replaced, _left) = {
      let mut place = lock(&self.words.place);
      place.standing = Some(standing);
      (place.waker.take(), mem::replace(&mut place.run, fresh))
    };
    self.words.raise_caught(caught);
    if let Some(replaced) = replaced {
      let_go(replaced, CallbackKind::Waker, caught);
    }
    Some(standing)
  }

  /// The flag, as a round of the flusher of `generation` takes it: ONE hold of the cell's lock,
  /// under which [`advance`](Self::advance) moves the generation that stands, reads that
  /// generation, and only where it is `generation` clears the flag, with one swap. Answers whether
  /// the flag was raised; `None` where a later generation stands, and the flag is left as it was,
  /// for that generation.
  ///
  /// So a flusher takes the flag only while it stands: its take comes before the advance that
  /// replaces it, or it reads the later generation, and takes nothing. A raise that comes after
  /// the advance, such as one that lands inside the new flusher's last flush, is never taken by
  /// the flusher it replaced, and stays for the new flusher's next round.
  fn take_flag(&self, generation: u64) -> Option<bool> {
    let state = lock(&self.cell.state);
    if state.standing == Some(generation) {
      Some(self.words.take_flag())
    } else {
      None
    }
  }

  /// What a sample reads of the flusher: the generation that stands, with its own run word.
  pub(crate) fn sampled(&self) -> Option<(u64, Run)> {
    self
      .cell
      .standing()
      .map(|generation| (generation, self.words.standing_run()))
  }

  /// A law's hook: `hook` runs once, in the next round, just before its take.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn before_take(&self, hook: impl FnOnce() + Send + 'static) {
    *self
      .before_take
      .lock()
      .unwrap_or_else(PoisonError::into_inner) = Some(Box::new(hook));
  }

  /// Runs the law's hook, where one was set.
  fn run_before_take(&self) {
    #[cfg(all(test, not(loom)))]
    {
      let hook = self
        .before_take
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
      if let Some(hook) = hook {
        hook();
      }
    }
  }
}

impl<D> Default for Flusher<D> {
  fn default() -> Self {
    Self::new()
  }
}

/// What one round of a flush answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Round {
  /// The flusher rests, until the team's flusher waker is called.
  Rest,
  /// The flusher ends: a later generation stands, or the team has finished.
  Ended,
  /// The last flush is done: the flusher's task tells its guard, which sends `Flushed`, and ends.
  Flushed,
}

/// What the task of a flusher keeps from one round to the next: the list a round works in, empty
/// between two rounds, and what its rounds left to go. Each keeps its room: once they have grown to
/// the largest round that the flusher meets, a round of a pooled team allocates nothing.
pub(crate) struct RoundLists<G: Claim> {
  /// The marks a round tells: those it drains from the late marks, which keep this list's room.
  told: Vec<Owed<G::Origin>>,
  /// The origin of each mark that a round told, or left untold: the task hands each to its guard,
  /// outside every round. No origin is let go inside a round.
  spent: Vec<G::Origin>,
  /// What the items of a stream held besides: it goes as the origins go.
  rest: Vec<Spent>,
}

impl<G: Claim> RoundLists<G> {
  pub(crate) const fn new() -> Self {
    Self {
      told: Vec::new(),
      spent: Vec::new(),
      rest: Vec::new(),
    }
  }

  /// The origins of the marks that the rounds told, in order: the task's, to hand to its guard,
  /// which lets each go. Emptied in place, the list keeps its room.
  pub(crate) fn spent(&mut self) -> &mut Vec<G::Origin> {
    &mut self.spent
  }

  /// What the items of a stream held besides, in order: the task's too, for its guard.
  pub(crate) fn rest(&mut self) -> &mut Vec<Spent> {
    &mut self.rest
  }
}

impl<G: Claim> Default for RoundLists<G> {
  fn default() -> Self {
    Self::new()
  }
}

impl<G: Claim> Drop for RoundLists<G> {
  /// Never unwinds: an origin that no guard took is let go here, under a catch, with nobody to
  /// tell; and what a stream's items held goes, as its own drop does.
  fn drop(&mut self) {
    self.spent.drain(..).for_each(discard);
    self.told.drain(..).for_each(Owed::discard);
  }
}

/// How a round of the flusher tells the marks that are owed, and finishes what a stream left: on
/// the round's clone, while its cell is open.
///
/// The cell is read before every call of the downstream: each mark, and each late lend's `settle`,
/// is a caller's code, and only an aborting stop's finish closes the cell while a round runs. Once
/// it reads closed, the round tells nothing more: a mark that it still holds goes to the task's
/// guard untold, with the rest, and is the aborting stop's to leave untold.
struct OnFlusher<'a, G: Claim, D, O> {
  cell: &'a FlusherCell<D>,
  /// The round's clone, out of the cell.
  clone: D,
  /// Whether the cell has read open so far.
  open: bool,
  record: &'a Record,
  spent: &'a mut Vec<G::Origin>,
  rest: &'a mut Vec<Spent>,
  caught: &'a mut Vec<Caught>,
  output: PhantomData<fn() -> O>,
}

impl<G: Claim, D: Downstream<G::Origin, O>, O> OnFlusher<'_, G, D, O> {
  /// Whether the downstream may be called: read again at each call.
  fn is_open(&mut self) -> bool {
    self.open = self.open && !self.cell.is_closed();
    self.open
  }

  /// Tells `owed` on the round's clone, where the cell reads open; what is left of it goes to the
  /// task's guard either way.
  fn mark(&mut self, owed: Owed<G::Origin>) {
    if !self.is_open() {
      owed.goes().leave_to(self.spent, self.rest);
      return;
    }
    let cell = self.cell;
    let is_open = || !cell.is_closed();
    let (untold, left) = acts::tell::<G::Origin, O, D>(
      &mut self.clone,
      owed,
      None,
      self.record,
      is_open,
      self.caught,
    );
    left.leave_to(self.spent, self.rest);
    self.spent.extend(untold.map(|ending| ending.origin));
  }

  /// `spent` goes to the task's guard, where it holds something.
  fn leave(&mut self, spent: Spent) {
    if !spent.is_empty() {
      self.rest.push(spent);
    }
  }
}

impl<G: Claim, D: Downstream<G::Origin, O>, O> Acts<G> for OnFlusher<'_, G, D, O> {
  fn tell(&mut self, owed: Owed<G::Origin>) {
    self.mark(owed);
  }

  /// Nothing: the round goes on with the list.
  fn help(&mut self, _: usize) {}

  fn spend(&mut self, spent: Spent) {
    self.leave(spent);
  }

  fn caught(&mut self) -> &mut Vec<Caught> {
    self.caught
  }
}

/// One round of the flusher of `generation`. It awaits nothing, so nothing can end it half way. In
/// order:
/// 1. where a later generation stands, it ends, and clears no flag and no mark;
/// 2. it clears the flag with one swap, before it flushes; where the flag read clear, it rests.
///    Steps 1 and 2 are ONE hold of the cell's lock, [`Flusher::take_flag`]: a flusher clears the
///    flag only while it stands, so a raise that comes after the advance that replaced it is
///    never its own to clear;
/// 3. it reads the last word;
/// 4. it takes its clone, and drains nothing before it has it. The clone is out with another
///    flusher: it rests, and that flusher calls the waker as it brings the clone back. A later
///    generation stands: it calls the waker, giving back the raise that its swap took, and it
///    ends. The cell is closed: it ends. The cell was never filled: no clone exists to tell a mark
///    on, so it drains nothing, and what was owed stays owed; it goes on as a poll that answered
///    `Ready`;
/// 5. with the clone in hand, it drains the late marks into the task's `told` list, and tells
///    each with its fate, under a catch. Then the team's late `lends`, one at a time, and as many
///    as wait now: a later hand raises the flusher again. Each claim is settled with its outcome,
///    its mark is told, and what its stream left is finished, before the next lend is taken.
///    The cell is read before every call of the downstream, since each `settled` and each `settle`
///    is a caller's code, and only an aborting stop's finish closes the cell while a round runs.
///    Where it reads closed, the round calls the downstream no more: no mark it holds is told from
///    then on, no flush is polled, and each lend left is settled with no mark. Then, where the
///    cell stayed open, one poll of `poll_flush`, under a catch, with the team's flusher waker;
///    then the clone goes back. The origin of each mark, told or not, moves to the task's `spent`
///    list, for its guard: no origin is let go inside a round, so a drop of one that blocks holds
///    no other mark, and not the clone;
/// 6. where a later generation stands as the clone goes back, it calls the waker, and ends;
/// 7. a poll that answered `Ready`, or panicked, with the last word set as step 3 read it, and the
///    flag read clear again once the clone is back: the last flush is done. A raise that came after
///    the drain, such as the push of a mark that a member owed late, leaves the flag raised, and
///    the round rests, so that the next round drains what was pushed. Otherwise too it rests: a
///    last flush asked for after step 3 is the next round's. So a node below whose `poll_flush`
///    wakes the team's flusher waker at every call raises the flag again inside every round: its
///    last flush is not done, and waits for the stop's deadline, or, with none, for an abort.
///
/// A mark or a `poll_flush` that panics goes into `caught`, under its call's name, and moves the
/// team's count of the downstream's panics in `record`; so does a `settle` of a late lend's, under
/// its own name, which moves no count.
pub(crate) fn round<G: Claim, O, D: Downstream<G::Origin, O>>(
  flusher: &Flusher<D>,
  generation: u64,
  late: &LateMarks<G::Origin>,
  lends: &LateLends<G>,
  record: &Record,
  lists: &mut RoundLists<G>,
  caught: &mut Vec<Caught>,
) -> Round {
  #[cfg(all(test, not(loom)))]
  tests::before_the_flag();
  let Some(raised) = flusher.take_flag(generation) else {
    return Round::Ended;
  };
  if !raised {
    return Round::Rest;
  }
  let last = flusher.words.last.load(Ordering::SeqCst);
  flusher.run_before_take();
  let clone = match flusher.cell.take(generation) {
    FlusherTaken::Held(clone) => clone,
    FlusherTaken::Out => return Round::Rest,
    FlusherTaken::Replaced => {
      flusher.words.raise_caught(caught);
      return Round::Ended;
    }
    FlusherTaken::Closed => return Round::Ended,
    FlusherTaken::Never => return if last { Round::Flushed } else { Round::Rest },
  };
  let RoundLists { told, spent, rest } = lists;
  let mut acts = OnFlusher::<'_, G, D, O> {
    cell: &flusher.cell,
    clone,
    open: true,
    record,
    spent,
    rest,
    caught: &mut *caught,
    output: PhantomData,
  };
  late.drain(told);
  for owed in told.drain(..) {
    acts.mark(owed);
  }
  // The late lends, one at a time: a claim is settled, and the cell read after its `settle`; open,
  // its mark is told before the next settle. Closed, what is left is settled with no mark, as a
  // finish settles what it finds.
  for _ in 0..lends.waiting() {
    match lends.next() {
      Some(Lend::Claim(unlent)) => {
        if let Some((owed, after, left)) = unlent.settle(&record.tally, acts.caught) {
          acts.mark(owed);
          after.finish::<G>(&mut acts);
          acts.leave(left);
        }
      }
      Some(Lend::Spent(spent)) => acts.leave(spent),
      None => break,
    }
  }
  let open = acts.is_open();
  let OnFlusher { mut clone, .. } = acts;
  let ready = if open {
    // The closure holds the clone and the team's waker alone.
    let polled = catch_unwind(AssertUnwindSafe(|| {
      clone.poll_flush(&mut Context::from_waker(&flusher.waker))
    }));
    match polled {
      Ok(poll) => poll.is_ready(),
      Err(payload) => {
        record.faulted();
        caught.push(Caught::new(CallbackKind::PollFlush, payload));
        true
      }
    }
  } else {
    false
  };
  match flusher.cell.put(generation, clone) {
    FlusherPut::Rested => {}
    FlusherPut::Replaced => {
      flusher.words.raise_caught(caught);
      return Round::Ended;
    }
    FlusherPut::Back(clone) => {
      let_go(clone, CallbackKind::Drop, caught);
      return Round::Ended;
    }
  }
  // The flag is read again after the drain: a last flush is not done while a raise waits for a
  // round, and the raise has already woken the flusher's task for it.
  if ready && last && !flusher.words.is_raised() {
    Round::Flushed
  } else {
    Round::Rest
  }
}

/// The act that makes the flusher's first clone, by `make_clone`, from the driver's own: it runs
/// only where the flusher's cell was never filled. The cell is read first, under its lock; the
/// clone is made once that lock is let go, under a catch; then the cell is filled, which takes the
/// lock again: only the driver fills or closes the cell, so nothing changes it in between. A fill
/// raises the flusher, so that a round tells what was owed meanwhile.
///
/// A clone that panics leaves the cell never filled, moves the team's count of the downstream's
/// panics in `record`, and its payload goes into `caught`, as a `Clone`: both drivers call this act
/// again at each sample, while the cell reads never filled. Answers whether it filled the cell.
pub(crate) fn first_clone<D>(
  flusher: &Flusher<D>,
  record: &Record,
  make_clone: impl FnOnce() -> D,
  caught: &mut Vec<Caught>,
) -> bool {
  if !flusher.cell.is_never_filled() {
    return false;
  }
  // The closure runs the caller's clone alone, and touches nothing of the crate's.
  match catch_unwind(AssertUnwindSafe(make_clone)) {
    Ok(clone) => match flusher.cell.fill(clone) {
      Ok(()) => {
        flusher.words.raise_caught(caught);
        true
      }
      Err(clone) => {
        let_go(clone, CallbackKind::Drop, caught);
        false
      }
    },
    Err(payload) => {
      record.faulted();
      caught.push(Caught::new(CallbackKind::Clone, payload));
      false
    }
  }
}

/// The driver's last flush, before the team's `Finish`: where the flusher's cell holds no clone,
/// the flusher's first clone is made once more, by `make_clone`, as [`first_clone`] makes it; then
/// the last word is set, and the flusher is raised, as [`Flusher::flush`] does.
///
/// The flusher's clone is never let go while the team runs, and no member is enlisted before the
/// flusher's cell holds its first clone: so a cell that holds no clone here was never filled, and
/// no member was ever enlisted. A pooled team owes no late mark there; a producer of a keyed or a
/// pipelined team can give an item up before any member is enlisted. Where this clone panics too,
/// the downstream itself is broken at the team's end, and a mark owed then would go untold: the
/// one road of an untold mark that the flusher's cell adds. An aborting stop asks for no last
/// flush, and its `Finish` waits for no flusher: a mark that has not been told when the finish
/// closes the flusher's cell stays untold. [`LateMarks`] lists every road of an untold mark, and
/// what the node below reads of its item.
///
/// The last flush is done once a round's poll of `poll_flush` returns, and the flag reads clear
/// after it ([`round`], step 7). So a node below whose `poll_flush` wakes the team's flusher waker
/// at every call delays the last flush until the stop's deadline, or, where the stop has none,
/// until an aborting stop ends the wait.
pub(crate) fn last_flush<D>(
  flusher: &Flusher<D>,
  record: &Record,
  make_clone: impl FnOnce() -> D,
  caught: &mut Vec<Caught>,
) {
  first_clone(flusher, record, make_clone, caught);
  flusher.flush(true, caught);
}

/// The wrapper around the task of the flusher of `generation`, over the team's flusher words.
///
/// At each poll it first reads, under its place's lock, whether its generation stands. Where it
/// does, the runtime's waker goes in the place, as a raise finds it there, and the wrapper takes
/// that generation's own run word; then the poll begins, [`RunWord::enter`]; then `inner` is
/// polled with the team's flusher waker, under a catch; then the poll ends, [`RunWord::leave`], on
/// every path. Both are made on the word it took: a later generation that stands meanwhile has a
/// word of its own, which they do not touch. Where a later generation stands already, it puts no
/// waker, and neither enters nor leaves any word: it polls `inner` once more, whose round ends at
/// its first step. It answers what `inner` answered, or what a poll of it panicked with, held
/// until its caller takes it out for its guard, so that an answer dropped with it lets it go under
/// a catch. The wrapper holds the future from the moment it is made: the future is let go in its
/// place, under a catch, as soon as it answered or panicked, and so is a future that is pending,
/// or was never polled, when the wrapper is dropped.
pub(crate) fn attended<F: Future>(
  words: std::sync::Arc<FlusherWords>,
  generation: u64,
  inner: F,
) -> impl Future<Output = Result<F::Output, Held<Box<dyn Any + Send>>>> {
  let inner = Held::new(inner);
  async move {
    let inner = pin!(inner.into_inner());
    let mut inner = Pinned::new(inner);
    let waker = Waker::from(std::sync::Arc::clone(&words));
    poll_fn(|cx| {
      let own = match words.attend(generation, cx.waker()) {
        Ok(own) => own,
        Err(payload) => {
          // A runtime's waker that cannot be kept would leave the flusher with no wake: the clone's
          // panic ends it, as a panic of a poll does.
          inner.let_go();
          return Poll::Ready(Err(Held::new(payload)));
        }
      };
      #[cfg(all(test, not(loom)))]
      tests::between_attend_and_enter();
      if let Some(own) = &own {
        own.enter();
      }
      // The closure polls the pinned future alone: one that unwinds is let go below, whole or not.
      let polled = catch_unwind(AssertUnwindSafe(|| match inner.future() {
        Some(future) => future.poll(&mut Context::from_waker(&waker)),
        None => Poll::Pending,
      }));
      if let Some(own) = &own {
        own.leave();
      }
      match polled {
        Ok(Poll::Ready(output)) => {
          // The output is held here while the future goes: nothing unwinds beside it.
          inner.let_go();
          Poll::Ready(Ok(output))
        }
        Ok(Poll::Pending) => Poll::Pending,
        Err(payload) => {
          inner.let_go();
          Poll::Ready(Err(Held::new(payload)))
        }
      }
    })
    .await
  }
}

/// What tells the supervisor that a flusher is gone: the twin of a member's exit guard, made before
/// the flusher's spawn and moved into its future, so that a future its runtime drops unpolled drops
/// it too. Told that the last flush is done, it sends `Flushed` at its drop; untold, it sends
/// `FlusherEnded`, with its generation. The send is its last act, and a send that finds the
/// supervisor gone is let go.
pub(crate) struct FlusherGuard {
  /// Held, so that the release of the flusher's sender, which can wake the supervisor's receiver,
  /// never unwinds.
  facts: Held<UnboundedSender<Fact>>,
  generation: u64,
  flushed: bool,
}

impl FlusherGuard {
  /// The exit guard of the flusher of `generation`, whose end fact goes to `facts`. It is told
  /// nothing yet.
  pub(crate) const fn new(facts: UnboundedSender<Fact>, generation: u64) -> Self {
    Self {
      facts: Held::new(facts),
      generation,
      flushed: false,
    }
  }

  /// The last flush is done: `Flushed` is sent at the guard's drop.
  pub(crate) const fn flushed(&mut self) {
    self.flushed = true;
  }
}

impl Drop for FlusherGuard {
  /// Never unwinds: the fact is the crate's own, and its send, whose wake is the runtime's, is
  /// made under a catch.
  fn drop(&mut self) {
    let fact = if self.flushed {
      Fact::Flushed(self.generation)
    } else {
      Fact::FlusherEnded(self.generation)
    };
    send_end(&self.facts, fact);
  }
}

/// Runs one flusher generation's task: drains owed marks and late lends in rounds until
/// flushed or ended, forwarding any caught callback panics and offloading drops to the blocking
/// pool.
#[allow(
  clippy::too_many_arguments,
  reason = "bundles the shared team handles moved into one spawned flusher task"
)]
pub(crate) fn spawn_task<R, G, O, D>(
  flusher: Arc<Flusher<D>>,
  generation: u64,
  late: Arc<LateMarks<G::Origin>>,
  lends: Arc<LateLends<G>>,
  record: Arc<Record>,
  facts: UnboundedSender<Fact>,
  observer: &std::sync::Arc<dyn Observer>,
) -> Result<<<R as RuntimeLite>::Spawner as AsyncSpawner>::JoinHandle<()>, Box<dyn Any + Send>>
where
  R: RuntimeLite,
  G: Claim,
  D: Downstream<G::Origin, O>,
{
  let guard = FlusherGuard::new(facts, generation);
  let words = flusher.shared();
  let inner_observer = Held::new(std::sync::Arc::clone(observer));
  let outer_observer = Held::new(std::sync::Arc::clone(observer));

  let inner = async move {
    let mut guard = guard;
    let observer = inner_observer;
    let mut lists = RoundLists::<G>::new();
    let mut caught = Vec::new();
    loop {
      let outcome = round::<G, O, D>(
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
          let drop_guard = FlusherDropGuard::new(spent, rest, payloads, std::sync::Arc::clone(obs));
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

  let attended = attended(words, generation, inner);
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
        let drop_guard = FlusherDropGuard::<G::Origin>::new(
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
  catch_unwind(AssertUnwindSafe(move || R::spawn(flusher_future)))
}

#[cfg(all(test, not(loom)))]
mod tests;
