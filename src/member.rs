//! A member's identity: its place in its team, and which state of that place; and its side of a
//! turn's doors.

use core::{
  any::Any,
  cell::RefCell,
  convert::Infallible,
  fmt,
  future::{Future, poll_fn},
  marker::PhantomData,
  mem,
  panic::AssertUnwindSafe,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::VecDeque,
  panic::{catch_unwind, resume_unwind},
};

use agnostic_lite::RuntimeLite;
use futures_channel::mpsc::UnboundedSender;
use hybrid_array::Array;
use packvec::Utf8Bytes;

use crate::{
  Activity, AlreadySettled, AsyncBuild, Build, BuildFailure, CallbackKind, CallbackPanic, Claim,
  Defect, Displacement, Downstream, EmitError, Event, Fate, Fault, Fingerprint, Loss, LossKind,
  Observer, Outcome, OutcomeKind, Parent, Stopping, Unanswered, Unbuilt,
  acts::{self, Acts, work_off},
  body::{Around, Call, Given, OnTask, OnThread},
  cell::{Back, DownstreamCell, LateMarks, Looked, Moved, Owed, Taken, Took, clone_waker, keep},
  claim::{Claims, Guarded, LateLends, Owing, Settlement, discard, dispose, let_go, message},
  driver::{Fact, Record, Words, send_end},
  entry::{After, Ending, Kept, Position, Spent},
  event::tell,
  heartbeat::{Beat, Fenced, Heartbeat},
  held::Held,
  intake::Intake,
  ledger::{Action, Input, Ledger, LostBatch, Stage, TurnKind},
  park::{MemberWaker, Pinned, attended, park, rest},
  pooled::{Envelope, Suspects, Unsent},
  quarantine::Quarantine,
  requests::{
    GenRequestCell, ParkError, ParkedRequest, PolledReserve, ReleaseReserve, RequestDrive,
    RequestStep, ServiceCell,
  },
  stop::{Ends, StopSignal},
  supervisor::MemberKind,
  sync::{Arc, AtomicBool, Mutex, Ordering, lock},
  tail::TailDoors,
  work::{Doors, Emit, EmitStep},
};

/// A member's place in its team: from 0 to the team's width, less one.
///
/// It names a place, and outlives the states built there: a rebuilt member keeps its index, and
/// takes the next [`Generation`]. Its `Display` is the number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MemberIndex(u32);

impl MemberIndex {
  /// The number.
  #[allow(dead_code, reason = "used by member loops, flusher, and driver")]
  pub(crate) const fn get(self) -> u32 {
    self.0
  }

  /// The place `index`.
  #[allow(dead_code, reason = "called from the supervisor")]
  pub(crate) const fn new(index: u32) -> Self {
    Self(index)
  }
}

impl fmt::Display for MemberIndex {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0, f)
  }
}

/// Which state of a member's place: 0 for the state built at the launch, and one more at each
/// rebuild.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Generation(u64);

impl Generation {
  /// The number: 0 at the launch, and one more at each rebuild.
  pub const fn get(self) -> u64 {
    self.0
  }

  /// Whether this is the state built at the launch, and not a rebuild.
  pub const fn is_first(self) -> bool {
    self.0 == 0
  }

  /// The generation `generation`.
  #[allow(dead_code, reason = "called from the supervisor")]
  pub(crate) const fn new(generation: u64) -> Self {
    Self(generation)
  }
}

/// One state of one member: its place in the team, and which state of that place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Member {
  index: MemberIndex,
  generation: Generation,
}

impl Member {
  /// The member's place in its team.
  pub const fn index(&self) -> MemberIndex {
    self.index
  }

  /// Which state of that place: 0 at the launch, and one more at each rebuild.
  pub const fn generation(&self) -> Generation {
    self.generation
  }

  /// The state `generation` of the place `index`.
  #[allow(dead_code, reason = "called from the supervisor")]
  pub(crate) const fn new(index: MemberIndex, generation: Generation) -> Self {
    Self { index, generation }
  }
}

/// One caught panic of a caller's own call, with the call's name.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Caught {
  /// The call that panicked.
  pub(crate) call: CallbackKind,
  /// What it panicked with: held, so that a list of caught panics that goes whole never unwinds.
  payload: Held<Box<dyn Any + Send>>,
}

impl Caught {
  /// A caught panic of `call`, which panicked with `payload`.
  pub(crate) const fn new(call: CallbackKind, payload: Box<dyn Any + Send>) -> Self {
    Self {
      call,
      payload: Held::new(payload),
    }
  }

  /// What it panicked with, as a law reads it.
  #[cfg(test)]
  pub(crate) fn payload(&self) -> &(dyn Any + Send) {
    &**self
      .payload
      .get()
      .expect("a caught panic keeps its payload until it is taken")
  }

  /// What it panicked with, out of its place: whoever takes it lets it go.
  pub(crate) fn into_payload(self) -> Box<dyn Any + Send> {
    self
      .payload
      .into_inner()
      .expect("a caught panic keeps its payload until it is taken")
  }
}

/// What tells the supervisor that a member is gone: the first value of a member's frame, so the
/// last to drop. Its drop sends the member's end fact, where it has one, as its last act.
///
/// It is told one of three things, or nothing:
/// - a stated end, [`stated`](Self::stated): the fact that the member's loop hands it, which it
///   sends;
/// - an end with nothing to say, [`quiet`](Self::quiet): the member was reclaimed at a stop, with no
///   fence, and the supervisor has finished with it. It sends nothing;
/// - a crash, [`crashed`](Self::crashed): the loop's catch caught one. It sends `Crashed`.
///
/// Untold, it was dropped with its member's future, from outside. It then reads its heartbeat's
/// mark: with the mark, it sends `Crashed`; with none, nothing at all, since the runtime is
/// stopping, or a stop's grace has let the task go. A thread is never dropped from outside, so a
/// thread's untold guard sends `Crashed`, mark or none. A send that finds the supervisor gone is
/// let go.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
pub(crate) struct ExitGuard {
  /// Held, so that the release of the member's sender, which can wake the supervisor's receiver,
  /// never unwinds.
  facts: Held<UnboundedSender<Fact>>,
  member: Member,
  kind: MemberKind,
  words: Arc<Words>,
  told: Option<Told>,
}

/// What an exit guard was told.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
enum Told {
  /// A stated end: the fact it sends.
  Stated(Fact),
  /// An end with nothing to say.
  Quiet,
  /// A crash.
  Crash,
}

#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
impl ExitGuard {
  /// The exit guard of `member`, a member of `kind`, whose end fact goes to `facts`, and whose
  /// heartbeat is among `words`. It is told nothing yet.
  pub(crate) fn new(
    facts: UnboundedSender<Fact>,
    member: Member,
    kind: MemberKind,
    words: Arc<Words>,
  ) -> Self {
    Self {
      facts: Held::new(facts),
      member,
      kind,
      words,
      told: None,
    }
  }

  /// A stated end: `fact` is sent at the guard's drop. Every end fact is told so: `Lost`,
  /// `Unbuilt`, `Exited`, `Late`, and the `Crashed` of a task that met the fence.
  pub(crate) fn stated(&mut self, fact: Fact) {
    self.told = Some(Told::Stated(fact));
  }

  /// An end with nothing to say: nothing is sent.
  pub(crate) fn quiet(&mut self) {
    self.told = Some(Told::Quiet);
  }

  /// A crash: `Crashed` is sent.
  pub(crate) fn crashed(&mut self) {
    self.told = Some(Told::Crash);
  }

  /// Tells the guard how its member's loop ended.
  pub(crate) fn tell(&mut self, end: End) {
    match end {
      End::Stated(fact) => self.stated(fact),
      End::Quiet => self.quiet(),
      End::Crash => self.crashed(),
    }
  }
}

impl Drop for ExitGuard {
  /// Never unwinds: the fact is the crate's own, and its send, whose wake is the runtime's, is
  /// made under a catch.
  fn drop(&mut self) {
    let crashed = Fact::Crashed(self.member);
    let fact = match self.told.take() {
      Some(Told::Stated(fact)) => Some(fact),
      Some(Told::Quiet) => None,
      Some(Told::Crash) => Some(crashed),
      None => match self.kind {
        MemberKind::Thread => Some(crashed),
        MemberKind::Task => self.words.heartbeat().is_fenced().then_some(crashed),
      },
    };
    if let Some(fact) = fact {
      send_end(&self.facts, fact);
    }
  }
}

/// One of the three marks a downstream is told of an item.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mark {
  /// The item is in a member's hands now.
  Begun,
  /// The item left those hands unsettled, and waits to be taken again.
  Requeued,
  /// The item emits nothing more, and this is what became of it.
  Settled(Fate),
}

/// What an item lent to a turn is filed under: the member's own copy of its claim's origin, made
/// at the send; where it was first received; and the member that works it.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Filed<Origin> {
  origin: Origin,
  first: Position,
  by: Option<Member>,
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<Origin> Filed<Origin> {
  /// Builds a filing for a test or model driving [`MemberDoors`] directly.
  #[cfg(test)]
  pub(crate) const fn new(origin: Origin, first: Position) -> Self {
    Self {
      origin,
      first,
      by: None,
    }
  }

  /// The parent the item's outputs, and its marks, are filed under.
  pub(crate) fn parent(&self) -> Parent<'_, Origin> {
    Parent::filed(&self.origin, self.first, self.by)
  }

  /// Lets the origin go, under a catch.
  pub(crate) fn let_go(self, caught: &mut Vec<Caught>) {
    let_go(self.origin, CallbackKind::Drop, caught);
  }
}

/// What a member reaches of the way below: its generation's downstream cell; the team's late
/// marks, where a `settled` mark goes that finds no clone in that cell; the team's flusher's waker,
/// which is called after each mark that is owed so; the team's record, which counts the
/// downstream's panics in a row; and the member itself, in whose turn its marks are told.
pub(crate) struct Downward<'c, D, Origin> {
  pub(crate) cell: &'c DownstreamCell<D, Origin>,
  pub(crate) late: &'c LateMarks<Origin>,
  pub(crate) flusher: &'c Waker,
  pub(crate) record: &'c Record,
  pub(crate) by: Option<Member>,
}

// By hand: references, and a member's name, which are `Copy` whatever the downstream and the
// origin are.
impl<D, Origin> Clone for Downward<'_, D, Origin> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<D, Origin> Copy for Downward<'_, D, Origin> {}

/// Owes `owed` to the team: it joins the late marks through the generation's cell, which keeps when
/// a generation with no clone last owed them a mark; then the flusher's waker is called, under a
/// catch, and what that call panicked with goes into `caught`, as a `Waker`. A list that is closed
/// hands it back: the team has finished, and the mark is let go, untold, under a catch, and what
/// that drop panicked with goes into `caught`, as a `Drop`. Where a clone rests in the cell again,
/// refilled since the mark found none, the mark is told on that clone instead.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
fn owe<Origin, O, D: Downstream<Origin, O>>(
  way: Downward<'_, D, Origin>,
  owed: Owed<Origin>,
  caught: &mut Vec<Caught>,
) {
  let mut owed = owed;
  // At most twice round: only the driver refills the cell, and only this member, which is here,
  // could vacate it again.
  loop {
    match way.cell.owe(owed, way.late) {
      Ok(mark) => return let_go_untold(ended(way, mark, caught), caught),
      Err(back) => match tell_on_clone::<Origin, O, D>(way, back, caught) {
        Ok(()) => return,
        Err(back) => owed = back,
      },
    }
  }
}

/// Tells `owed` on the clone that rests in `way`'s cell, for an act that names no item, and lets
/// what is left of it go under a catch. Where the cell holds no clone, or is closed, the mark is
/// handed back.
fn tell_on_clone<Origin, O, D: Downstream<Origin, O>>(
  way: Downward<'_, D, Origin>,
  owed: Owed<Origin>,
  caught: &mut Vec<Caught>,
) -> Result<(), Owed<Origin>> {
  match Out::of(way, None) {
    Taken::Held(out) => {
      out.tell::<O>(owed, caught);
      Ok(())
    }
    Taken::Nothing | Taken::Closed => Err(owed),
  }
}

/// Calls the team's flusher's waker, under a catch, after a mark joined the late marks, or as a
/// body lets go of a door whose flush is not done: what that call panicked with goes into `caught`,
/// as a `Waker`.
fn raise_flusher<D, Origin>(way: Downward<'_, D, Origin>, caught: &mut Vec<Caught>) {
  // The closure calls the flusher's waker alone, and touches nothing of the crate's.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(|| way.flusher.wake_by_ref())) {
    caught.push(Caught::new(CallbackKind::Waker, payload));
  }
}

/// What the end of an act calls for FIRST, before anything of a caller's that the act held is let
/// go: where the mark the driver left for that act joined the late marks, the flusher's waker, at
/// once. A drop of a caller's may wait for what that mark's `settled` releases, and the raise that
/// leads to it must not wait for that drop. Where the team has finished, the mark is answered, for
/// its caller to let go last, with the rest.
#[must_use]
fn ended<D, Origin>(
  way: Downward<'_, D, Origin>,
  mark: Moved<Origin>,
  caught: &mut Vec<Caught>,
) -> Option<Owed<Origin>> {
  match mark {
    Moved::Nothing => None,
    Moved::Late => {
      raise_flusher(way, caught);
      None
    }
    Moved::Finished(owed) => Some(owed),
  }
}

/// Lets go of the mark that [`ended`] answered, where it answered one, untold, under a catch: what
/// that drop panicked with goes into `caught`, as a `Drop`.
fn let_go_untold<Origin>(untold: Option<Owed<Origin>>, caught: &mut Vec<Caught>) {
  if let Some(untold) = untold {
    untold.let_go(caught);
  }
}

/// A generation's clone of the downstream, out of its cell for one poll or one mark. It goes back
/// on every path: an unwind's too, through its drop.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
struct Out<'c, D, Origin> {
  way: Downward<'c, D, Origin>,
  clone: Option<D>,
  /// The waker it goes back with: that of a door's wait that may be pending in it, where one may
  /// be.
  parked: Option<Waker>,
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<'c, D, Origin> Out<'c, D, Origin> {
  /// The clone, taken out of `way`'s cell with the waker it rested with, for an act that names the
  /// item first received at `place`, where it names one. Where no clone rests there, the cell's own
  /// answer: it holds none, or it is closed.
  fn of(way: Downward<'c, D, Origin>, place: Option<Position>) -> Taken<Self> {
    match way.cell.take(place) {
      Taken::Held((clone, parked)) => Taken::Held(Self {
        way,
        clone: Some(clone),
        parked,
      }),
      Taken::Nothing => Taken::Nothing,
      Taken::Closed => Taken::Closed,
    }
  }

  /// The clone, taken out of `way`'s cell for a poll of its flush that its member parks on, which
  /// names no item, with the waker it rested with; and whether the waiter of a flush that stays in
  /// the cell wakes `waker` already, read in the same hold. Where no clone rests there, the cell's
  /// own answer.
  fn flushing(way: Downward<'c, D, Origin>, waker: &Waker) -> Taken<(Self, Parks)> {
    match way.cell.take_flushing(waker) {
      Taken::Held((clone, parked, kept)) => Taken::Held((
        Self {
          way,
          clone: Some(clone),
          parked,
        },
        if kept { Parks::Kept } else { Parks::Changed },
      )),
      Taken::Nothing => Taken::Nothing,
      Taken::Closed => Taken::Closed,
    }
  }

  /// A door's poll is about to wait in the clone, with `waker`: the clone goes back with it,
  /// however that poll ends. The waker it came out with is kept where `will_wake` reads it as the
  /// same one, and else `waker` is cloned, under a catch, before the waker it replaces is let go
  /// under a catch, and what that drop panicked with goes into `caught`, as a `Waker`. Where the
  /// clone panics, the clone keeps the waker it came out with, and what the clone panicked with is
  /// answered.
  fn attend(&mut self, waker: &Waker, caught: &mut Vec<Caught>) -> Result<(), Box<dyn Any + Send>> {
    match keep(self.parked.take(), waker, caught) {
      Ok(kept) => {
        self.parked = Some(kept);
        Ok(())
      }
      Err((kept, payload)) => {
        self.parked = kept;
        Err(payload)
      }
    }
  }

  /// The door's wait in the clone was spent, or the clone is a fresh one: it goes back with no
  /// waker, and the one it held is let go under a catch, and what its drop panicked with goes into
  /// `caught`, as a `Waker`.
  fn spent(&mut self, caught: &mut Vec<Caught>) {
    if let Some(parked) = self.parked.take() {
      #[cfg(all(test, not(loom)))]
      tests::hook(tests::Hook::WhileTheSpentWakerGoes);
      let_go(parked, CallbackKind::Waker, caught);
    }
  }

  /// The end of an act that the node below refused, by its `poll_ready` or by its `send`: the act
  /// that named the item ends first, under the cell's lock; only then is the spent waker let go,
  /// and the clone put back. So a reclaim that lands inside that waker's drop, or the clone's,
  /// finds no act in flight for the item, and tells its mark at once.
  fn refused(mut self, caught: &mut Vec<Caught>) {
    // Where the cell was closed meanwhile, the act has ended inside this door as well.
    let _ = self.end_named_act(caught);
    self.spent(caught);
    self.put(caught);
  }

  /// The act the clone is out for has ended, and the clone stays out for one that names no item.
  /// Answers whether its cell is still open: a cell that was closed meanwhile moved the mark that
  /// the driver left for that act to the late marks, and the flusher's waker is called after it.
  fn end_named_act(&mut self, caught: &mut Vec<Caught>) -> bool {
    match self.way.cell.end_named_act(self.way.late) {
      Ok(()) => true,
      Err(mark) => {
        let_go_untold(ended(self.way, mark, caught), caught);
        false
      }
    }
  }

  /// Tells `owed` on the clone, through the one teller of the marks that are owed, and puts the
  /// clone back; then what is left of the mark goes, under a catch.
  ///
  /// Where the mark completed its stream's fate, and the cell was closed inside that very mark, the
  /// clone is called no more: the stream's `ended` is owed to the team's late marks, and the
  /// flusher's waker is called FIRST, before the clone goes.
  fn tell<O>(mut self, owed: Owed<Origin>, caught: &mut Vec<Caught>)
  where
    D: Downstream<Origin, O>,
  {
    let way = self.way;
    let (untold, left) = acts::tell::<Origin, O, D>(
      self.downstream(),
      owed,
      way.by,
      way.record,
      || !way.cell.is_closed(),
      caught,
    );
    let untold = untold.and_then(|ending| owe_ending(way, ending, caught));
    self.put(caught);
    left.let_go(caught);
    let_go_untold(untold, caught);
  }

  /// The clone.
  fn downstream(&mut self) -> &mut D {
    self
      .clone
      .as_mut()
      .expect("a clone that is out stays out until it goes back")
  }

  /// Puts the clone back, with the waker it holds, and answers whether it went back. A cell that
  /// was closed meanwhile hands both back, and the answer is `false`. A mark that the driver left
  /// in the closed cell for the act the clone was out for joined the late marks inside the cell's
  /// door, before the clone was handed back: the flusher's waker is called FIRST. Only then are the
  /// clone, with any wait parked in it, and the waker let go, each under a catch, and what their
  /// drops panicked with goes into `caught`, as a `Drop` and as a `Waker`: a caller's drop runs
  /// last.
  fn put(mut self, caught: &mut Vec<Caught>) -> bool {
    if let Some(clone) = self.clone.take() {
      let parked = self.parked.take();
      if let Err(Back {
        clone,
        parked,
        mark,
      }) = self.way.cell.put(clone, parked, self.way.late)
      {
        let untold = ended(self.way, mark, caught);
        let_go(clone, CallbackKind::Drop, caught);
        if let Some(parked) = parked {
          let_go(parked, CallbackKind::Waker, caught);
        }
        let_go_untold(untold, caught);
        return false;
      }
    }
    true
  }

  /// Puts the clone back from a poll of its flush, as [`put`](Self::put) does, and with `waiter`,
  /// in the same hold: the waker of a member that parks on that flush, or `None` where the flush is
  /// done. The waiter that rested in the cell before is let go once the lock is let go, under a
  /// catch. A closed cell hands back what it hands `put`, and the waiter with it: the flusher is
  /// raised first, where `put` raises it, and they are let go after it, as `put` lets them go.
  fn put_flushed(mut self, waiter: Option<Waker>, caught: &mut Vec<Caught>) -> bool {
    let Some(clone) = self.clone.take() else {
      return true;
    };
    let parked = self.parked.take();
    match self
      .way
      .cell
      .put_flushed(clone, parked, waiter, self.way.late)
    {
      Ok(before) => {
        if let Some(before) = before {
          let_go(before, CallbackKind::Waker, caught);
        }
        true
      }
      Err((
        Back {
          clone,
          parked,
          mark,
        },
        waiter,
      )) => {
        let untold = ended(self.way, mark, caught);
        let_go(clone, CallbackKind::Drop, caught);
        if let Some(parked) = parked {
          let_go(parked, CallbackKind::Waker, caught);
        }
        if let Some(waiter) = waiter {
          let_go(waiter, CallbackKind::Waker, caught);
        }
        let_go_untold(untold, caught);
        false
      }
    }
  }

  /// Vacates the cell after the clone's own code panicked: the clone does not go back.
  ///
  /// The cell reads vacated first (or closed, moving any mark left for this act to the late marks,
  /// whose flusher is raised before any caller value is dropped); only then are the panicked
  /// clone, any parked waker, and any mark that a finished team leaves untold let go under catches
  /// of their own.
  fn vacate(mut self, caught: &mut Vec<Caught>) {
    let clone = self.clone.take();
    let parked = self.parked.take();
    let untold = match self.way.cell.vacate(self.way.late) {
      Ok(()) => None,
      Err(mark) => ended(self.way, mark, caught),
    };
    if let Some(clone) = clone {
      let_go(clone, CallbackKind::Drop, caught);
    }
    if let Some(parked) = parked {
      let_go(parked, CallbackKind::Waker, caught);
    }
    let_go_untold(untold, caught);
  }
}

impl<D, Origin> Drop for Out<'_, D, Origin> {
  /// An unwind out of the downstream's own code: the clone goes back with the waker it holds, or,
  /// where its cell was closed meanwhile, both are let go under a catch, with nobody to tell. A
  /// mark that the driver left there joined the late marks inside the cell's door, and the
  /// flusher's waker is called FIRST, before the two are let go; where the team has finished, the
  /// mark is let go last, untold, under a catch.
  fn drop(&mut self) {
    if let Some(clone) = self.clone.take() {
      let parked = self.parked.take();
      if let Err(Back {
        clone,
        parked,
        mark,
      }) = self.way.cell.put(clone, parked, self.way.late)
      {
        // An unwind runs this drop: what the waker's call panicked with is disposed of, as a
        // second panic here would abort the process.
        let mut caught = Vec::new();
        let untold = ended(self.way, mark, &mut caught);
        for caught in caught {
          dispose(caught.into_payload());
        }
        discard(clone);
        if let Some(parked) = parked {
          discard(parked);
        }
        if let Some(untold) = untold {
          untold.discard();
        }
      }
    }
  }
}

/// Owes the `ended` of the stream whose fate `ending` is to the team's late marks, past a cell that
/// was closed, and calls the flusher's waker after it. Where the team has finished, the mark is
/// answered, for its caller to let go last.
fn owe_ending<D, Origin>(
  way: Downward<'_, D, Origin>,
  ending: Ending<Origin>,
  caught: &mut Vec<Caught>,
) -> Option<Owed<Origin>> {
  match way.late.push(Owed::Ended(ending)) {
    Ok(()) => {
      raise_flusher(way, caught);
      None
    }
    Err(owed) => Some(owed),
  }
}

/// What a mark found in its downstream cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Marked {
  /// It was told, on the clone that rested there.
  Told,
  /// No clone rested there: none was put there yet, or its member let it go, and the cell was
  /// vacated.
  NoClone,
  /// The cell is closed.
  Closed,
}

/// Tells the downstream `mark` of the item that `parent` names: the clone is taken out of `way`'s
/// cell, for an act that names the item first received at `place`, where it names one; the mark is
/// called under a catch, and the clone goes back with the waker it came out with. A `begun` and a
/// `requeued` name their item, and a `settled` whose mark its member held names none. A cell that
/// holds no clone, or is closed, tells no mark: a member whose cells were closed tells the
/// downstream nothing more. Answers what the mark found.
///
/// `parent` is read once the clone is out, and only then. A mark that panics goes into `caught`,
/// as a `Mark`, and moves the team's count of the downstream's panics.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) fn mark<'p, Origin: 'p, O, D: Downstream<Origin, O>>(
  way: Downward<'_, D, Origin>,
  mark: Mark,
  place: Option<Position>,
  parent: impl FnOnce() -> Parent<'p, Origin>,
  caught: &mut Vec<Caught>,
) -> Marked {
  let mut out = match Out::of(way, place) {
    Taken::Held(out) => out,
    Taken::Nothing => return Marked::NoClone,
    Taken::Closed => return Marked::Closed,
  };
  let parent = parent();
  let clone = out.downstream();
  // The closure holds the clone alone, and the clone goes back whatever the mark did.
  let told = catch_unwind(AssertUnwindSafe(|| match mark {
    Mark::Begun => clone.begun(parent),
    Mark::Requeued => clone.requeued(parent),
    Mark::Settled(fate) => clone.settled(parent, fate),
  }));
  if let Err(payload) = told {
    way.record.faulted();
    caught.push(Caught::new(CallbackKind::Mark, payload));
  }
  out.put(caught);
  Marked::Told
}

/// Tells the node below that the item whose claim was just settled emits nothing more: its
/// `settled` mark, with its fate. Answers whether the mark was told on the member's clone.
///
/// - Owed in the claim's place, at `at`: the clone is taken out FIRST, for an act that names the
///   item, and only then is the mark taken from its place, under the claims' lock. So a reclaim that
///   lands in between finds that act in flight, and leaves the mark in the cell for it; one that
///   lands before finds the mark in its place, and tells it itself; the member then finds the mark
///   gone, and tells nothing. Where the cell holds no clone, the mark moves from its place to the
///   team's late marks under the claims' lock, and the flusher's waker is called after it.
/// - Held, since the claims were closed before it found its place: it is told on the clone that
///   rests in the cell, and owed to the team where the cell holds none.
///
/// What is left of the mark is let go once it is told, under a catch.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) fn settled_mark<G: Claim, O, D: Downstream<G::Origin, O>>(
  way: Downward<'_, D, G::Origin>,
  claims: &Claims<G>,
  at: usize,
  mark: Owing<G::Origin>,
  caught: &mut Vec<Caught>,
) -> bool {
  let first = match mark {
    Owing::InPlace(first) => first,
    Owing::Held(owed) => return held_mark::<G::Origin, O, D>(way, owed, caught),
  };
  #[cfg(all(test, not(loom)))]
  tests::hook(tests::Hook::AfterTheSettlement);
  // At most twice round: only the driver refills the cell, between this member's look and its
  // owe, and only this member could vacate it again.
  let out = loop {
    match Out::of(way, Some(first)) {
      Taken::Held(out) => break out,
      Taken::Nothing | Taken::Closed => {
        if let Some(moved) = claims.owe_mark(at, way.cell, way.late) {
          let_go_untold(ended(way, moved, caught), caught);
          return false;
        }
      }
    }
  };
  #[cfg(all(test, not(loom)))]
  tests::hook(tests::Hook::WithTheCloneOut);
  let Some(owed) = claims.take_mark(at) else {
    out.put(caught);
    return false;
  };
  out.tell::<O>(owed, caught);
  true
}

/// Tells `owed`, a `settled` mark that its member holds, on the clone that rests in `way`'s cell,
/// for an act that names no item; where the cell holds no clone, it is owed to the team. Answers
/// whether it was told on the clone.
fn held_mark<Origin, O, D: Downstream<Origin, O>>(
  way: Downward<'_, D, Origin>,
  owed: Owed<Origin>,
  caught: &mut Vec<Caught>,
) -> bool {
  match tell_on_clone::<Origin, O, D>(way, owed, caught) {
    Ok(()) => true,
    Err(owed) => {
      owe::<Origin, O, D>(way, owed, caught);
      false
    }
  }
}

/// What one step of a door's wait answered: another step stands ready, the poll ends here, or the
/// door answered.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Stepped<T> {
  /// Another step stands ready, with no park between.
  Go,
  /// The poll ends here: a thread parks, a task answers `Pending`, and the `Sim` parks its member.
  Park,
  /// The door answered.
  Done(T),
}

/// The per-generation state a turn's doors read and write: the generation's heartbeat, the member's
/// `Beat`, its stop signal, which lanes the downstream closed to this generation, whether this turn
/// vacated the downstream cell, and whether the body let go of a polled door before it answered.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
pub(crate) struct DoorState<'t> {
  pub(crate) heartbeat: &'t Heartbeat,
  /// The word the member last wrote into its heartbeat.
  pub(crate) beat: &'t Beat,
  pub(crate) stop: &'t StopSignal,
  /// The lanes that an earlier door of this generation read `Closed` for, by their index.
  pub(crate) closed: &'t mut [bool],
  /// Whether a downstream panic vacated the generation's cell during this turn.
  pub(crate) vacated: &'t AtomicBool,
  /// Whether the body let go of a polled door before it answered.
  pub(crate) dropped: &'t AtomicBool,
  pub(crate) request: &'t GenRequestCell,
  pub(crate) services: &'t ServiceCell,
  /// Whether the body let go of a polled request door before it answered.
  pub(crate) request_dropped: &'t AtomicBool,
}

/// Cleans up after an `emit` door that its body let go of, between two polls of a body's future:
/// over shared references alone, since the body's future still holds the turn's doors.
///
/// Where `dropped` is clear, this does nothing and writes no heartbeat. Where `dropped` is set and
/// the cell holds a parked readiness wait, it writes `Emitting` with the door bit clear, replaces
/// the parked clone with a fresh one under a catch (`Clone`), puts the fresh clone back before
/// dropping the spent waker and the old clone under catches of their own, clears any cell waiter,
/// and writes `restore`, an activity with its door bit: the word its caller found, or `Working`
/// with the door bit clear. Where the fresh clone panics, the old clone is let go and the cell is
/// vacated, moving the team's count without giving up any item. Where the cell holds no parked
/// readiness wait, it clears any parked flush or refill waiter, and writes `restore` where the word
/// reads another. The flush that a cleared waiter stood for is the team's flusher's already: it was
/// called as the door was let go. A heartbeat write that meets the fence returns [`Fenced`] at
/// once.
pub(crate) fn change_parked_clone<D: Clone, Origin>(
  way: Downward<'_, D, Origin>,
  heartbeat: &Heartbeat,
  beat: &Beat,
  dropped: &AtomicBool,
  vacated: &AtomicBool,
  restore: (Activity, bool),
  caught: &mut Vec<Caught>,
) -> Result<(), Fenced> {
  if !dropped.swap(false, Ordering::Relaxed) {
    return Ok(());
  }
  let kept = beat.reading();
  if way.cell.is_parked() {
    heartbeat.set(beat, Activity::Emitting, kept.stage, kept.call, false)?;
    let Taken::Held(mut out) = Out::of(way, None) else {
      if let Some(waiter) = way.cell.clear_waiter() {
        let_go(waiter, CallbackKind::Waker, caught);
      }
      return heartbeat.set(beat, restore.0, kept.stage, kept.call, restore.1);
    };
    if out.parked.is_some() {
      // The closure reads the clone alone, and touches nothing of the crate's.
      match catch_unwind(AssertUnwindSafe(|| D::clone(out.downstream()))) {
        Ok(fresh) => {
          let left = mem::replace(out.downstream(), fresh);
          let spent = out.parked.take();
          out.put(caught);
          if let Some(spent) = spent {
            let_go(spent, CallbackKind::Waker, caught);
          }
          let_go(left, CallbackKind::Drop, caught);
        }
        Err(payload) => {
          way.record.faulted();
          caught.push(Caught::new(CallbackKind::Clone, payload));
          out.vacate(caught);
          vacated.store(true, Ordering::Relaxed);
        }
      }
    } else {
      out.put(caught);
    }
    if let Some(waiter) = way.cell.clear_waiter() {
      let_go(waiter, CallbackKind::Waker, caught);
    }
    return heartbeat.set(beat, restore.0, kept.stage, kept.call, restore.1);
  }
  if way.cell.has_waiter() {
    heartbeat.set(beat, Activity::Emitting, kept.stage, kept.call, false)?;
    if let Some(waiter) = way.cell.clear_waiter() {
      let_go(waiter, CallbackKind::Waker, caught);
    }
    return heartbeat.set(beat, restore.0, kept.stage, kept.call, restore.1);
  }
  if kept.activity != restore.0 || kept.door != restore.1 {
    heartbeat.set(beat, restore.0, kept.stage, kept.call, restore.1)?;
  }
  Ok(())
}

/// Cleans up after a request door that its body let go while pending, between two polls of a
/// body's future: over shared references alone, since the body's future still holds the turn's
/// doors.
///
/// Where `request_dropped` is clear, this does nothing and writes no heartbeat. Where it is set
/// and `request` holds a parked reserve or reply, it writes `Requesting` with the door bit clear
/// so any hang in a service waiter's waker blames nobody, takes the parked wait out, releases a
/// reserve under a `Waker` catch or drops a reply under a `Drop` catch, drops the parked waker
/// under a `Waker` catch, and writes `restore`, as [`change_parked_clone`] does. Where nothing
/// rests in `request`, it writes `restore` where the word reads another. A heartbeat write that
/// meets the fence returns [`Fenced`] at once.
fn clean_parked_request(
  request: &GenRequestCell,
  heartbeat: &Heartbeat,
  beat: &Beat,
  request_dropped: &AtomicBool,
  restore: (Activity, bool),
  caught: &mut Vec<Caught>,
) -> Result<(), Fenced> {
  if !request_dropped.swap(false, Ordering::Relaxed) {
    return Ok(());
  }
  let kept = beat.reading();
  if request.has_parked() {
    heartbeat.set(beat, Activity::Requesting, kept.stage, kept.call, false)?;
    match request.take() {
      Taken::Held((ParkedRequest::Reserve(reserve), waker)) => {
        reserve.release(caught);
        let_go(waker, CallbackKind::Waker, caught);
      }
      Taken::Held((ParkedRequest::Reply(reply), waker)) => {
        let_go(waker, CallbackKind::Waker, caught);
        reply.drop_catching(caught);
      }
      Taken::Nothing | Taken::Closed => {}
    }
    return heartbeat.set(beat, restore.0, kept.stage, kept.call, restore.1);
  }
  if kept.activity != restore.0 || kept.door != restore.1 {
    heartbeat.set(beat, restore.0, kept.stage, kept.call, restore.1)?;
  }
  Ok(())
}

/// Takes any stale entry out of `cell` and releases or drops it under catch. Returns `false` if
/// the cell is closed.
fn evict_request_cell(cell: &GenRequestCell, caught: &mut Vec<Caught>) -> bool {
  match cell.take() {
    Taken::Held((ParkedRequest::Reserve(reserve), waker)) => {
      reserve.release(caught);
      let_go(waker, CallbackKind::Waker, caught);
      true
    }
    Taken::Held((ParkedRequest::Reply(reply), waker)) => {
      let_go(waker, CallbackKind::Waker, caught);
      reply.drop_catching(caught);
      true
    }
    Taken::Nothing => true,
    Taken::Closed => false,
  }
}

/// Releases or stashes a thing handed back by [`GenRequestCell::park`] alongside its waker.
fn release_park_rejected(
  thing: ParkedRequest<crate::requests::ErasedReserve, crate::requests::ErasedReply>,
  waker: Waker,
  request: &mut dyn RequestDrive,
  caught: &mut Vec<Caught>,
) {
  match thing {
    ParkedRequest::Reserve(reserve) => {
      reserve.release(caught);
      let_go(waker, CallbackKind::Waker, caught);
    }
    ParkedRequest::Reply(reply) => {
      let_go(waker, CallbackKind::Waker, caught);
      request.stash_reply(reply);
    }
  }
}

/// Whether a member parks on a poll of its flush, and with which waker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Parks {
  /// Nobody parks on it: the one-shot flush that follows a mark.
  Nobody,
  /// Its member does, with a waker that the waiter in the cell wakes already.
  Kept,
  /// Its member does, with a waker that the cell does not hold yet.
  Changed,
}

/// What one poll of `poll_flush` answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flushed {
  /// The flush is done, or panicked (counted and caught), and the clone returned to an open cell.
  Ready,
  /// The flush waits below, and the clone rests in its open cell.
  Pending,
  /// The clone came back to a closed cell: the cell closed during `poll_flush`.
  Closed,
}

/// One poll of the downstream's `poll_flush`, with the flusher's waker, so that what a mark made
/// ready below does not wait for the turn's end. The poll runs under `Emitting`, with the door bit
/// clear, and `Working` is written again after it; a write that meets the fence skips the poll and
/// answers `Err(Fenced)`. The clone is out for that one poll, and goes back with the waker it came
/// out with. A cell that is empty or closed polls nothing.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) fn flush_once<Origin, O, D: Downstream<Origin, O>>(
  way: Downward<'_, D, Origin>,
  heartbeat: &Heartbeat,
  beat: &Beat,
  caught: &mut Vec<Caught>,
) -> Result<(), Fenced> {
  let kept = beat.reading();
  heartbeat.set(beat, Activity::Emitting, kept.stage, kept.call, false)?;
  if let Taken::Held(out) = Out::of(way, None) {
    let _ = flush::<Origin, O, D>(
      out,
      &mut Context::from_waker(way.flusher),
      Parks::Nobody,
      caught,
    );
  }
  heartbeat.set(beat, Activity::Working, kept.stage, kept.call, kept.door)
}

/// One poll of the downstream's `poll_flush` on the clone that `out` holds, under a catch; then the
/// clone goes back, with the waker it came out with: a flush lets no wait go. A panic there goes
/// into `caught`, as a `PollFlush`, and reads as [`Flushed::Ready`] while the cell is open. A clone
/// that comes back to a closed cell answers [`Flushed::Closed`] whatever the poll returned.
///
/// Where its member `parks` on this flush, a `Pending` leaves the waker of `cx` in the cell, apart
/// from any door's wait, in the same hold as the put: a reclaim that closes the cell after that
/// put wakes it, whatever the node below does. A waiter there that wakes it already, as the take
/// read, stays, and nothing is cloned. Else the waker is cloned under a catch, and replaces it; a
/// clone that panics goes into `caught`, as a `Waker`, and the flush reads as [`Flushed::Ready`],
/// as one that panicked does, since nothing could wake its member. A flush that is done takes the
/// waiter away. The one-shot flush that follows a mark parks no one, and leaves the cell's waiter
/// as it was.
///
/// A panic is counted among the downstream's panics in a row before the clone goes back: a put to
/// a cell closed meanwhile drops the clone, whose drop is another party's code, and a send that it
/// leads to on another member, which clears that count, comes after this panic, and must find it
/// counted.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
fn flush<Origin, O, D: Downstream<Origin, O>>(
  mut out: Out<'_, D, Origin>,
  cx: &mut Context<'_>,
  parks: Parks,
  caught: &mut Vec<Caught>,
) -> Flushed {
  let record = out.way.record;
  let clone = out.downstream();
  // The closure holds the clone alone, and the clone goes back whatever the poll did.
  let mut polled = match catch_unwind(AssertUnwindSafe(|| clone.poll_flush(cx))) {
    Ok(poll) => poll,
    Err(payload) => {
      record.faulted();
      caught.push(Caught::new(CallbackKind::PollFlush, payload));
      Poll::Ready(())
    }
  };
  let back = match (parks, polled) {
    // Nobody parks on this flush, or its waiter rests in the cell already: the put keeps it.
    (Parks::Nobody, _) | (Parks::Kept, Poll::Pending) => out.put(caught),
    (Parks::Kept | Parks::Changed, Poll::Ready(())) => out.put_flushed(None, caught),
    // The closure clones another party's waker alone, and touches nothing of the crate's.
    (Parks::Changed, Poll::Pending) => {
      match catch_unwind(AssertUnwindSafe(|| clone_waker(cx.waker()))) {
        Ok(waiter) => out.put_flushed(Some(waiter), caught),
        Err(payload) => {
          caught.push(Caught::new(CallbackKind::Waker, payload));
          polled = Poll::Ready(());
          out.put_flushed(None, caught)
        }
      }
    }
  };
  if !back {
    return Flushed::Closed;
  }
  match polled {
    Poll::Ready(()) => Flushed::Ready,
    Poll::Pending => Flushed::Pending,
  }
}

/// Tells `ledger` that the item at `at` emitted an output: at a loss, it is never asked again.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
fn emitted(ledger: &mut Ledger, at: usize) {
  // Empty, and so with nothing allocated: an output sent is recorded, and calls for nothing.
  let mut recorded = Vec::new();
  ledger.handle(Input::Emitted(at), &mut recorded);
  debug_assert!(
    recorded.is_empty(),
    "an output sent is recorded, and calls for nothing"
  );
}

/// Ends an `emit` after a heartbeat write met the fence: no claim is taken. Where the emit still
/// holds its output, it is handed back as [`EmitError::GivenUp`]; where the output already went
/// below and only its flush was pending, it answers `Ok`.
fn finish_fenced<O>(emit: &mut Emit<O>) -> Result<(), EmitError<O>> {
  emit.step = EmitStep::Begin;
  match emit.output.take() {
    Some(output) => Err(EmitError::GivenUp(output)),
    None => Ok(()),
  }
}

/// Whether the downstream closed `lane` to this generation.
fn is_lane_closed(closed: &[bool], lane: usize) -> bool {
  closed.get(lane).copied().unwrap_or(false)
}

/// The downstream answered closed for an item of `lane`: this generation asks it for that lane no
/// more.
fn close_lane(closed: &mut [bool], lane: usize) {
  debug_assert!(
    lane < closed.len(),
    "an item's lane is one of its team's vocabulary"
  );
  if let Some(closed) = closed.get_mut(lane) {
    *closed = true;
  }
}

/// A member's side of a turn's doors: its ledger, its claims, the way below, what each item is
/// filed under, the generation's heartbeat, stop signal and flags, and what a caller's code
/// panicked with at those doors.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct MemberDoors<'t, G: Claim, D> {
  ledger: &'t mut Ledger,
  claims: &'t Claims<G>,
  /// The generation's downstream cell, the team's late marks, its flusher's waker and its record.
  way: Downward<'t, D, G::Origin>,
  /// What each item lent to the turn is filed under, at its place.
  filed: &'t [Filed<G::Origin>],
  heartbeat: &'t Heartbeat,
  /// The word the member last wrote into its heartbeat.
  beat: &'t Beat,
  stop: &'t StopSignal,
  /// The lanes that an earlier door of this generation read `Closed` for, by their index.
  closed: &'t mut [bool],
  /// Whether a downstream panic vacated the generation's cell during this turn.
  vacated: &'t AtomicBool,
  /// Whether the body let go of a polled door before it answered.
  dropped: &'t AtomicBool,
  request: &'t GenRequestCell,
  services: &'t ServiceCell,
  /// Whether the body let go of a polled request door before it answered.
  request_dropped: &'t AtomicBool,
  /// What a caller's code panicked with, at these doors, each under the name of its call. It is
  /// the member's own, and shared with nobody: `is_withdrawn` has `&self`, and borrows it only to
  /// append what a reading caught, once the claim's code has returned.
  caught: RefCell<Vec<Caught>>,
  /// What the settles of a stream's item left to be finished at the turn's boundary: held as
  /// `caught` is, since a reading of a withdrawal can settle a claim too.
  after: RefCell<After<G::Origin>>,
  /// Why the turn's stream is interrupted at its boundary, where a door gave it up.
  cause: Option<Displacement>,
  /// Whether these are a `finish`'s doors. An output goes below as a tail, filed under the one
  /// entry of `filed`, whose item was settled before: no claim is read for it, the ledger hears
  /// nothing, and the clone goes out for an act that names no item.
  tail: bool,
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<'t, G: Claim, D> MemberDoors<'t, G, D> {
  /// The doors of one turn of `ledger`'s, over `claims`; its outputs go downstream through `way`,
  /// each filed under its item's place in `filed`, writing the generation's heartbeat and reading
  /// its stop signal and flags through `state`.
  pub(crate) fn new(
    ledger: &'t mut Ledger,
    claims: &'t Claims<G>,
    way: Downward<'t, D, G::Origin>,
    filed: &'t [Filed<G::Origin>],
    state: DoorState<'t>,
  ) -> Self {
    Self {
      ledger,
      claims,
      way,
      filed,
      heartbeat: state.heartbeat,
      beat: state.beat,
      stop: state.stop,
      closed: state.closed,
      vacated: state.vacated,
      dropped: state.dropped,
      request: state.request,
      services: state.services,
      request_dropped: state.request_dropped,
      caught: RefCell::new(Vec::new()),
      after: RefCell::new(After::default()),
      cause: None,
      tail: false,
    }
  }

  /// The same doors, for a `finish`: `filed` has the one entry that its outputs are filed under.
  pub(crate) const fn of_a_tail(mut self) -> Self {
    self.tail = true;
    self
  }

  /// Shared cleanup handle for [`park::in_call`](crate::park::in_call), copying only shared
  /// references.
  const fn cleanup(&self) -> Cleanup<'t, D, G::Origin> {
    Cleanup {
      heartbeat: self.heartbeat,
      beat: self.beat,
      way: self.way,
      dropped: self.dropped,
      vacated: self.vacated,
      request: self.request,
      request_dropped: self.request_dropped,
    }
  }

  /// What tells the body that its member is to end, copying only shared references.
  const fn ends(&self) -> Ends<'t> {
    Ends::new(self.stop, self.heartbeat)
  }

  /// Whether the item at `at` is one of a stream's.
  fn is_streamed(&self, at: usize) -> bool {
    self.filed.get(at).is_some_and(|filed| filed.first.streamed)
  }

  /// The team gives the item at `at` up, with `outcome`: ONE take of its claim, which is settled
  /// so through the claims' door; its `settled` mark is told as any settled mark is, from its
  /// place, and one poll of the flush follows a mark told on the member's clone; and the ledger is
  /// told that the item left the turn. A take that finds nothing tells nothing: the item was
  /// settled before.
  ///
  /// A stream's item whose output could not go below gives its stream up too, at the turn's
  /// boundary: what follows it would be emitted past a gap. One that a stop gave up does not: what
  /// is queued behind it is the stop's.
  ///
  /// A tail has no item in hand: nothing is given up for it.
  fn give_up<O>(&mut self, at: usize, outcome: Unanswered<G::Fault>)
  where
    D: Downstream<G::Origin, O>,
  {
    if self.tail {
      return;
    }
    let Some(claim) = self.claims.take(at) else {
      return;
    };
    if self.is_streamed(at) && matches!(outcome, Unanswered::Displaced(Displacement::Undelivered)) {
      note(&mut self.cause, Displacement::GivenUp);
    }
    let caught = self.caught.get_mut();
    let Settlement {
      mark, own, after, ..
    } = self.claims.settle_taken(
      at,
      claim,
      outcome,
      Outcome::Unanswered,
      |_| {},
      &self.way.record.tally,
      caught,
    );
    self.after.get_mut().join(after);
    if settled_mark::<G, O, D>(self.way, self.claims, at, mark, caught) {
      let _ = flush_once::<G::Origin, O, D>(self.way, self.heartbeat, self.beat, caught);
    }
    if let Some(own) = own {
      let_go(own, CallbackKind::Drop, caught);
    }
    // Empty, and so with nothing allocated: an item given up is recorded, and calls for nothing.
    let mut recorded = Vec::new();
    self.ledger.handle(Input::GivenUp(at), &mut recorded);
    debug_assert!(
      recorded.is_empty(),
      "an item given up is recorded, and calls for nothing"
    );
  }

  /// A door is let go while a waiter stands in the member's cell: the flush that the door still
  /// waited for is nobody's now, so the team's flusher is called, and its next round goes on from
  /// it. This comes as the door goes, and not with the poll's cleanup: the next door of the same
  /// poll may take that waiter out before, a poll that unwinds is cleaned up by nobody, and a poll
  /// may go on for long. Where the door waited for a clone, that is a round for nothing.
  ///
  /// The call is made under `Emitting`, with the door bit clear, so that a waker of the runtime's
  /// that hangs blames no item. A write that meets the fence is ignored: whoever takes the
  /// generation back calls the flusher too.
  fn leave_the_flush(&self) {
    let stage = self.ledger.stage();
    let _ = self
      .heartbeat
      .set(self.beat, Activity::Emitting, stage, true, false);
    // Empty, and so with nothing allocated, unless the waker panicked. The doors are not borrowed
    // while it runs.
    let mut caught = Vec::new();
    raise_flusher(self.way, &mut caught);
    if !caught.is_empty() {
      self.caught.borrow_mut().append(&mut caught);
    }
  }

  /// A request's door is let go while its reply rests in the member's cell: the request was sent,
  /// and nobody waits for its answer now. Its service reads it withdrawn from here on. This comes as
  /// the door goes, and not with the poll's cleanup, since a poll may go on for long. What the reply
  /// holds of a caller's still waits for that cleanup.
  ///
  /// A withdrawal may run a waker of the service's: it is made under `Requesting`, with the door bit
  /// clear, so that one that hangs blames no item. A write that meets the fence is ignored: whoever
  /// takes the generation back withdraws the reply that it finds here, and one that is out goes
  /// here.
  fn withdraw_the_request(&self) {
    let stage = self.ledger.stage();
    let _ = self
      .heartbeat
      .set(self.beat, Activity::Requesting, stage, true, false);
    let Some((mut reply, waker)) = self.request.take_reply() else {
      return;
    };
    // Empty, and so with nothing allocated, unless a waker panicked. The doors are not borrowed
    // while it runs.
    let mut caught = Vec::new();
    reply.withdraw(&mut caught);
    match self.request.park(ParkedRequest::Reply(reply), waker) {
      Ok(()) => {}
      Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
        let_go(waker, CallbackKind::Waker, &mut caught);
        match thing {
          ParkedRequest::Reply(reply) => reply.drop_catching(&mut caught),
          ParkedRequest::Reserve(reserve) => reserve.release(&mut caught),
        }
      }
    }
    if !caught.is_empty() {
      self.caught.borrow_mut().append(&mut caught);
    }
  }

  /// The write of a door that its body let go of: `Working`, with the call bit, and with the door
  /// bit clear. What the body does in the rest of that poll is the body's own time, and no longer
  /// a wait of that door's. A write that meets the fence is ignored: the poll's end meets it again.
  fn write_let_go(&self) {
    let stage = self.ledger.stage();
    let _ = self
      .heartbeat
      .set(self.beat, Activity::Working, stage, true, false);
  }

  /// Takes out what a caller's code panicked with at these doors, each with the name of its call,
  /// for whoever tells the observer.
  pub(crate) fn caught(&mut self) -> Vec<Caught> {
    mem::take(self.caught.get_mut())
  }

  /// Takes out what the settles at these doors left to be finished, for the turn's boundary.
  pub(crate) fn after(&mut self) -> After<G::Origin> {
    mem::take(self.after.get_mut())
  }

  /// Looks into an empty downstream cell with `cx`'s waker, as a door waits for a refilled clone.
  /// Where a clone rests again, the next step starts at `Begin`; where the cell is closed, it
  /// enters the closed-cell write; where still empty, it enters `StopWrite` if the stop is raised
  /// and parks otherwise. A waker clone that panics gives the item up, drops the unsent output
  /// under a catch, and lets the panic go on.
  fn look_vacated<O>(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>>
  where
    D: Downstream<G::Origin, O>,
  {
    let at = emit.at;
    match self.way.cell.look(cx.waker(), self.caught.get_mut()) {
      Ok(Looked::Filled) => {
        emit.step = EmitStep::Begin;
        Stepped::Go
      }
      Ok(Looked::Closed) => {
        emit.step = EmitStep::ClosedCellWrite;
        Stepped::Go
      }
      Ok(Looked::Empty) => {
        if self.stop.is_raised() {
          if let Some(waiter) = self.way.cell.clear_waiter() {
            let_go(waiter, CallbackKind::Waker, self.caught.get_mut());
          }
          emit.step = EmitStep::StopWrite;
          Stepped::Go
        } else {
          // This live door parked its refill waiter in the cell: clear any dropped-door mark from
          // an earlier door in the same poll so cleanup preserves this live wait.
          self.dropped.store(false, Ordering::Relaxed);
          emit.step = EmitStep::Begin;
          Stepped::Park
        }
      }
      Err(panic) => {
        let stage = self.ledger.stage();
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_ok()
        {
          self.give_up::<O>(at, Unanswered::Displaced(Displacement::Undelivered));
        }
        if let Some(output) = emit.output.take() {
          let_go(output, CallbackKind::Drop, self.caught.get_mut());
        }
        if let Some(panic) = panic.into_inner() {
          resume_unwind(panic);
        }
        emit.step = EmitStep::Begin;
        Stepped::Done(Ok(()))
      }
    }
  }

  /// Polls `poll_flush` on `out` inside an `emit` whose output has already gone below, moving
  /// `emit` to its next step.
  fn poll_flush_in_emit<O>(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
    out: Out<'_, D, G::Origin>,
    parks: Parks,
  ) -> Stepped<Result<(), EmitError<O>>>
  where
    D: Downstream<G::Origin, O>,
  {
    match flush::<G::Origin, O, D>(out, cx, parks, self.caught.get_mut()) {
      Flushed::Ready => {
        emit.step = EmitStep::SentWrite;
        Stepped::Go
      }
      Flushed::Closed => {
        emit.step = EmitStep::ClosedCellWrite;
        Stepped::Go
      }
      Flushed::Pending => {
        if self.stop.is_raised() {
          if let Some(waiter) = self.way.cell.clear_waiter() {
            let_go(waiter, CallbackKind::Waker, self.caught.get_mut());
          }
          emit.step = EmitStep::StopWrite;
          Stepped::Go
        } else {
          // This live door parked its flush waiter in the cell: clear any dropped-door mark from
          // an earlier door in the same poll so cleanup preserves this live wait.
          self.dropped.store(false, Ordering::Relaxed);
          emit.step = EmitStep::Begin;
          Stepped::Park
        }
      }
    }
  }

  /// The act of one `emit` poll, after the write of `Emitting`: polls `poll_ready` and `send`
  /// where the output is still held, and `poll_flush` once it is sent. Every outcome moves `emit`
  /// to its next step (a write of `Working`, or `Begin` before `Park`).
  fn poll_emit_act<O>(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>>
  where
    D: Downstream<G::Origin, O>,
  {
    let at = emit.at;
    let Some(output) = emit.output.take() else {
      return match Out::flushing(self.way, cx.waker()) {
        Taken::Held((out, parks)) => self.poll_flush_in_emit(cx, emit, out, parks),
        Taken::Nothing => self.look_vacated(cx, emit),
        Taken::Closed => {
          emit.step = EmitStep::ClosedCellWrite;
          Stepped::Go
        }
      };
    };
    // The clone is out for this item's emit: a reclaim that closes the cell meanwhile names it. A
    // tail's item was settled before, and its mark waits for no act.
    let place = self
      .filed
      .get(at)
      .map(|filed| filed.first)
      .filter(|_| !self.tail);
    let mut out = match Out::of(self.way, place) {
      Taken::Held(out) => out,
      Taken::Nothing => {
        emit.output = Some(output);
        return self.look_vacated(cx, emit);
      }
      Taken::Closed => {
        emit.output = Some(output);
        emit.step = EmitStep::ClosedCellWrite;
        return Stepped::Go;
      }
    };
    let caught = self.caught.get_mut();
    if !mem::replace(&mut emit.polled, true) && out.parked.is_some() {
      // An earlier door left its wait in this clone: this door polls a fresh one. The closure
      // reads the clone, which is vacated on panic.
      let fresh = match catch_unwind(AssertUnwindSafe(|| D::clone(out.downstream()))) {
        Ok(fresh) => fresh,
        Err(payload) => {
          self.way.record.faulted();
          caught.push(Caught::new(CallbackKind::Clone, payload));
          out.vacate(caught);
          self.vacated.store(true, Ordering::Relaxed);
          emit.output = Some(output);
          emit.step = EmitStep::PanickedWrite;
          return Stepped::Go;
        }
      };
      let left = mem::replace(out.downstream(), fresh);
      out.spent(caught);
      let_go(left, CallbackKind::Drop, caught);
    }
    let Some(filed) = self.filed.get(at) else {
      out.put(caught);
      emit.output = Some(output);
      emit.step = EmitStep::ClosedCellWrite;
      return Stepped::Go;
    };
    let parent = if self.tail {
      // Under the hook's own member: in a keyed team, another may have worked the item.
      Parent::filed(&filed.origin, filed.first, self.way.by).after_the_last()
    } else {
      filed.parent()
    };
    // Should the downstream's own code unwind, the clone goes back as one that this door's wait
    // may be pending in.
    if let Err(panic) = out.attend(cx.waker(), caught) {
      // The clone of this poll's waker panicked: the clone goes back with the wait it held. The
      // output never went below, and the team gives its item up before the panic goes on, so that
      // a body that catches the panic and answers the item finds it settled. Then the output is
      // let go under a catch, so that no drop of the caller's runs inside the unwind, and the
      // panic goes on, as it was.
      if out.parked.is_some() {
        self.dropped.store(true, Ordering::Relaxed);
      }
      out.put(caught);
      let stage = self.ledger.stage();
      if self
        .heartbeat
        .set(self.beat, Activity::Working, stage, true, false)
        .is_ok()
      {
        self.give_up::<O>(at, Unanswered::Displaced(Displacement::Undelivered));
      }
      let_go(output, CallbackKind::Drop, self.caught.get_mut());
      resume_unwind(panic);
    }
    // Another party's code may have run with the clone out: the drops of a spent waker and of a
    // changed clone above, and the clone of this poll's waker. A reclaim that landed inside it
    // closed the cell: the door calls the downstream no more, and hands its output back, as a door
    // that finds its cell closed does.
    if out.way.cell.is_closed() {
      out.put(caught);
      emit.output = Some(output);
      emit.step = EmitStep::ClosedCellWrite;
      return Stepped::Go;
    }
    // The closure holds the clone, which is vacated on panic, and the door's context.
    let ready = catch_unwind(AssertUnwindSafe(|| out.downstream().poll_ready(cx, parent)));
    let ready = match ready {
      Ok(ready) => ready,
      Err(payload) => {
        self.way.record.faulted();
        caught.push(Caught::new(CallbackKind::PollReady, payload));
        out.vacate(caught);
        self.vacated.store(true, Ordering::Relaxed);
        emit.output = Some(output);
        emit.step = EmitStep::PanickedWrite;
        return Stepped::Go;
      }
    };
    match ready {
      Poll::Pending => {
        // This live door is parking its wait in the cell: clear any dropped-door mark from an
        // earlier door in the same poll so cleanup does not replace this door's clone.
        let had_dropped = self.dropped.swap(false, Ordering::Relaxed);
        // A clone that came back to a closed cell was let go with the wait its `poll_ready`
        // parked, and nothing would wake this door: it enters the closed-cell path.
        if !out.put(caught) {
          emit.output = Some(output);
          emit.step = EmitStep::ClosedCellWrite;
          return Stepped::Go;
        }
        if had_dropped && let Some(waiter) = self.way.cell.clear_waiter() {
          let_go(waiter, CallbackKind::Waker, caught);
        }
        emit.output = Some(output);
        if self.stop.is_raised() {
          // This door is stopping rather than parking a live wait: mark its readiness wait for
          // between-poll cleanup so an async body that parks elsewhere does not hold the permit.
          self.dropped.store(true, Ordering::Relaxed);
          emit.step = EmitStep::StopWrite;
          return Stepped::Go;
        }
        emit.step = EmitStep::Begin;
        return Stepped::Park;
      }
      Poll::Ready(Err(_)) => {
        close_lane(self.closed, parent.lane_index());
        out.refused(caught);
        emit.output = Some(output);
        emit.step = EmitStep::ClosedWrite;
        return Stepped::Go;
      }
      Poll::Ready(Ok(())) => {}
    }
    // `poll_ready` is a caller's code: a reclaim that landed inside it closed the cell. The door
    // calls the downstream no more: the clone goes back to the closed cell, which lets it go with
    // the room it took, and the output is handed back.
    if out.way.cell.is_closed() {
      out.put(caught);
      emit.output = Some(output);
      emit.step = EmitStep::ClosedCellWrite;
      return Stepped::Go;
    }
    // The closure holds the clone, which is vacated on panic, and the output, which the send takes.
    let sent = catch_unwind(AssertUnwindSafe(|| out.downstream().send(parent, output)));
    match sent {
      Ok(Ok(())) => self.way.record.sent(),
      Ok(Err(closed)) => {
        self.way.record.sent();
        close_lane(self.closed, parent.lane_index());
        out.refused(caught);
        emit.output = Some(closed.into_inner());
        emit.step = EmitStep::ClosedWrite;
        return Stepped::Go;
      }
      Err(payload) => {
        self.way.record.faulted();
        caught.push(Caught::new(CallbackKind::Send, payload));
        if !self.tail {
          emitted(self.ledger, at);
        }
        out.vacate(caught);
        self.vacated.store(true, Ordering::Relaxed);
        emit.step = EmitStep::PanickedWrite;
        return Stepped::Go;
      }
    }
    if !self.tail {
      emitted(self.ledger, at);
    }
    // The send has ended, and the wait that this door's `poll_ready` answered `Ready` from is
    // spent. Its waker comes off the clone, and the clone goes back first, which ends the act that
    // named the item; only then is the waker let go. Its drop is another party's code: a reclaim
    // that lands inside it finds no act in flight, and tells that item's mark at once. The flush
    // takes the clone again, and a cell closed by then is called no more.
    let spent = out.parked.take();
    let back = out.put(caught);
    if let Some(spent) = spent {
      #[cfg(all(test, not(loom)))]
      tests::hook(tests::Hook::WhileTheSpentWakerGoes);
      let_go(spent, CallbackKind::Waker, caught);
    }
    if !back {
      emit.step = EmitStep::ClosedCellWrite;
      return Stepped::Go;
    }
    match Out::flushing(self.way, cx.waker()) {
      Taken::Held((out, parks)) => self.poll_flush_in_emit(cx, emit, out, parks),
      Taken::Nothing => self.look_vacated(cx, emit),
      Taken::Closed => {
        emit.step = EmitStep::ClosedCellWrite;
        Stepped::Go
      }
    }
  }

  /// Restores `Working`, drops pending request values under a catch, and resumes a caught waker
  /// or poll panic back to the body after every reserve or reply held out has been let go.
  fn unwind_request(
    &mut self,
    stage: Option<Stage>,
    request: &mut dyn RequestDrive,
    payload: Box<dyn Any + Send>,
  ) -> ! {
    self.request_dropped.store(false, Ordering::Relaxed);
    let _ = self
      .heartbeat
      .set(self.beat, Activity::Working, stage, true, false);
    request.drop_pending(self.caught.get_mut());
    resume_unwind(payload);
  }

  /// Starts an owned reserve under the service cell's lock and parks it in the request cell.
  fn start_request_reserve(
    &mut self,
    cx: &mut Context<'_>,
    request: &mut dyn RequestDrive,
    stage: Option<Stage>,
  ) -> Stepped<()> {
    if self.stop.is_raised() || self.heartbeat.is_fenced() || self.request.is_closed() {
      request.set_step(RequestStep::StopWrite);
      return Stepped::Go;
    }
    let reserve = match request.start_reserve(self.services) {
      Ok(reserve) => reserve,
      Err(refusal) => {
        request.set_step(RequestStep::RefusedWrite(refusal));
        return Stepped::Go;
      }
    };
    let waker = match keep(None, cx.waker(), self.caught.get_mut()) {
      Ok(waker) => waker,
      Err((kept, payload)) => {
        reserve.release(self.caught.get_mut());
        if let Some(kept) = kept {
          let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        }
        self.unwind_request(stage, request, payload);
      }
    };
    match self.request.park(ParkedRequest::Reserve(reserve), waker) {
      Ok(()) => {
        request.set_step(RequestStep::ReserveWrite);
        Stepped::Go
      }
      Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
        release_park_rejected(thing, waker, request, self.caught.get_mut());
        request.set_step(RequestStep::StopWrite);
        Stepped::Go
      }
    }
  }

  /// Takes the parked reserve out of the request cell, polls it under a catch, sends when ready,
  /// and parks the reserve or the reply receiver back in the cell.
  fn poll_request_reserve(
    &mut self,
    cx: &mut Context<'_>,
    request: &mut dyn RequestDrive,
    stage: Option<Stage>,
  ) -> Stepped<()> {
    if self.stop.is_raised() || self.heartbeat.is_fenced() {
      request.set_step(RequestStep::ReserveWrite);
      return Stepped::Go;
    }
    let (mut reserve, kept) = match self.request.take() {
      Taken::Closed => {
        request.set_step(RequestStep::StopWrite);
        return Stepped::Go;
      }
      Taken::Nothing => {
        if self.stop.is_raised() || self.heartbeat.is_fenced() {
          request.set_step(RequestStep::StopWrite);
        } else {
          request.set_step(RequestStep::StartReserveWrite);
        }
        return Stepped::Go;
      }
      Taken::Held((ParkedRequest::Reserve(reserve), kept)) => (reserve, kept),
      Taken::Held((ParkedRequest::Reply(reply), kept)) => {
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        request.stash_reply(reply);
        request.set_step(RequestStep::StopWrite);
        return Stepped::Go;
      }
    };
    if self.stop.is_raised() || self.heartbeat.is_fenced() {
      reserve.release(self.caught.get_mut());
      let_go(kept, CallbackKind::Waker, self.caught.get_mut());
      request.set_step(RequestStep::StopWrite);
      return Stepped::Go;
    }
    let polled = {
      let caught = self.caught.get_mut();
      // The closure polls the parked reserve and may send through it; `reserve` stays intact on
      // unwind so it is released outside the unwind before the panic goes on to the body.
      catch_unwind(AssertUnwindSafe(|| {
        request.poll_reserve(cx, &mut reserve, caught)
      }))
    };
    match polled {
      Err(payload) => {
        reserve.release(self.caught.get_mut());
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        self.unwind_request(stage, request, payload);
      }
      Ok(PolledReserve::Pending) => {
        let waker = match keep(Some(kept), cx.waker(), self.caught.get_mut()) {
          Ok(waker) => waker,
          Err((kept, payload)) => {
            reserve.release(self.caught.get_mut());
            if let Some(kept) = kept {
              let_go(kept, CallbackKind::Waker, self.caught.get_mut());
            }
            self.unwind_request(stage, request, payload);
          }
        };
        match self.request.park(ParkedRequest::Reserve(reserve), waker) {
          Ok(()) => {
            if self.stop.is_raised() || self.heartbeat.is_fenced() {
              request.set_step(RequestStep::ReserveWrite);
              Stepped::Go
            } else {
              self.request_dropped.store(false, Ordering::Relaxed);
              request.set_step(RequestStep::ReserveWrite);
              Stepped::Park
            }
          }
          Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
            release_park_rejected(thing, waker, request, self.caught.get_mut());
            request.set_step(RequestStep::StopWrite);
            Stepped::Go
          }
        }
      }
      Ok(PolledReserve::Refused(refusal)) => {
        reserve.release(self.caught.get_mut());
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        request.set_step(RequestStep::RefusedWrite(refusal));
        Stepped::Go
      }
      Ok(PolledReserve::Sent(reply)) => {
        reserve.release(self.caught.get_mut());
        let waker = match keep(Some(kept), cx.waker(), self.caught.get_mut()) {
          Ok(waker) => waker,
          Err((kept, payload)) => {
            reply.drop_catching(self.caught.get_mut());
            if let Some(kept) = kept {
              let_go(kept, CallbackKind::Waker, self.caught.get_mut());
            }
            self.unwind_request(stage, request, payload);
          }
        };
        match self.request.park(ParkedRequest::Reply(reply), waker) {
          Ok(()) => {
            request.set_step(RequestStep::ReplyWrite);
            Stepped::Go
          }
          Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
            release_park_rejected(thing, waker, request, self.caught.get_mut());
            request.set_step(RequestStep::StopWrite);
            Stepped::Go
          }
        }
      }
    }
  }

  /// Takes the parked reply receiver out of the request cell, polls it under a catch, and either
  /// moves to the final `Working` write or re-parks it.
  fn poll_request_reply(
    &mut self,
    cx: &mut Context<'_>,
    request: &mut dyn RequestDrive,
    stage: Option<Stage>,
  ) -> Stepped<()> {
    if self.stop.is_raised() || self.heartbeat.is_fenced() {
      request.set_step(RequestStep::ReplyWrite);
      return Stepped::Go;
    }
    let (mut reply, kept) = match self.request.take() {
      Taken::Closed | Taken::Nothing => {
        request.set_step(RequestStep::StopWrite);
        return Stepped::Go;
      }
      Taken::Held((ParkedRequest::Reply(reply), kept)) => (reply, kept),
      Taken::Held((ParkedRequest::Reserve(reserve), kept)) => {
        reserve.release(self.caught.get_mut());
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        request.set_step(RequestStep::StopWrite);
        return Stepped::Go;
      }
    };
    if self.stop.is_raised() || self.heartbeat.is_fenced() {
      let_go(kept, CallbackKind::Waker, self.caught.get_mut());
      request.stash_reply(reply);
      request.set_step(RequestStep::StopWrite);
      return Stepped::Go;
    }
    // The closure polls the parked reply receiver alone; `reply` stays intact on unwind so it is
    // dropped on this thread under a `Drop` catch before the panic goes on to the body.
    let polled = catch_unwind(AssertUnwindSafe(|| request.poll_reply(cx, &mut reply)));
    match polled {
      Err(payload) => {
        reply.drop_catching(self.caught.get_mut());
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        self.unwind_request(stage, request, payload);
      }
      Ok(Poll::Ready(())) => {
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        reply.drop_catching(self.caught.get_mut());
        request.set_step(RequestStep::AnsweredWrite);
        Stepped::Go
      }
      Ok(Poll::Pending) => {
        let waker = match keep(Some(kept), cx.waker(), self.caught.get_mut()) {
          Ok(waker) => waker,
          Err((kept, payload)) => {
            reply.drop_catching(self.caught.get_mut());
            if let Some(kept) = kept {
              let_go(kept, CallbackKind::Waker, self.caught.get_mut());
            }
            self.unwind_request(stage, request, payload);
          }
        };
        match self.request.park(ParkedRequest::Reply(reply), waker) {
          Ok(()) => {
            if self.stop.is_raised() || self.heartbeat.is_fenced() {
              request.set_step(RequestStep::ReplyWrite);
              Stepped::Go
            } else {
              self.request_dropped.store(false, Ordering::Relaxed);
              request.set_step(RequestStep::ReplyWrite);
              Stepped::Park
            }
          }
          Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
            release_park_rejected(thing, waker, request, self.caught.get_mut());
            request.set_step(RequestStep::StopWrite);
            Stepped::Go
          }
        }
      }
    }
  }
}

impl<O, G: Claim, D: Downstream<G::Origin, O>> Doors<O, G::Answer> for MemberDoors<'_, G, D> {
  /// Past the fence each item that the body did not answer is the team's: it reads as settled from
  /// then on, as every other door says of it, whether the team has taken its claim by now or not.
  fn is_answered(&self, at: usize) -> bool {
    self.heartbeat.is_fenced() || !self.claims.holds(at)
  }

  fn is_given_up(&self, at: usize) -> bool {
    <Self as Doors<O, G::Answer>>::is_answered(self, at) && !self.ledger.is_answered(at)
  }

  /// A caller's `is_withdrawn` that panics reads `false`, and its payload is kept under that
  /// call's name: no code of a claim's unwinds a body. A withdrawal reads `true` only where the
  /// claim is still unsettled after the reading: a settlement by the supervisor during the reading
  /// comes first, as does the fence, past which the item reads as settled; and a `settle` that the
  /// reading made, where its claim came back to a closed cell, is kept under its own name.
  ///
  /// What the reading caught is kept apart, and joins the doors' own once the claim has answered:
  /// the doors are not borrowed while the claim's code runs, so a claim that reads a sibling's
  /// withdrawal through these same doors finds them free.
  fn is_withdrawn(&self, at: usize) -> bool {
    // Empty, and so with nothing allocated, unless a call of the caller's panicked.
    let mut caught = Vec::new();
    let owes = |after| self.after.borrow_mut().join(after);
    let answer = withdrawn::<G, O, D>(self.claims, self.way, at, owes, &mut caught);
    if !caught.is_empty() {
      self.caught.borrow_mut().append(&mut caught);
    }
    answer && !self.heartbeat.is_fenced()
  }

  fn is_stopping(&self) -> bool {
    Ends::new(self.stop, self.heartbeat).is_stopping()
  }

  fn door_dropped(&self) {
    self.dropped.store(true, Ordering::Relaxed);
    if self.way.cell.has_waiter() {
      self.leave_the_flush();
    }
    self.write_let_go();
  }

  fn request_dropped(&self) {
    self.request_dropped.store(true, Ordering::Relaxed);
    if self.request.has_parked() {
      self.withdraw_the_request();
    }
    self.write_let_go();
  }

  fn give_up_stream(&mut self) {
    if self.is_streamed(0) {
      note(&mut self.cause, Displacement::GivenUp);
    }
  }

  /// An item settled already hands its answer back with no heartbeat write. Otherwise the
  /// heartbeat write comes BEFORE the take: a write that meets the fence hands the answer back and
  /// takes nothing. Then ONE take settles the claim through the claims' own door, which reads once
  /// whether they were closed since the take; then its `settled` mark is told, or owed to the team
  /// where the cell holds no clone; and where it was told on this member's clone, one poll of the
  /// flush follows under `Emitting`.
  ///
  /// Where the claims were closed, the claim reads the outcome that closed them: the answer is
  /// handed back, and the ledger is told that the team gave the item up, and not that it was
  /// answered.
  fn answer(&mut self, at: usize, answer: G::Answer) -> Result<(), AlreadySettled<G::Answer>> {
    if !self.claims.holds(at) {
      return Err(AlreadySettled::new(answer));
    }
    if self.heartbeat.progress(self.beat).is_err() {
      return Err(AlreadySettled::new(answer));
    }
    let Some(claim) = self.claims.take(at) else {
      return Err(AlreadySettled::new(answer));
    };
    let caught = self.caught.get_mut();
    let Settlement {
      mark, own, after, ..
    } = self.claims.settle_taken(
      at,
      claim,
      answer,
      Outcome::Answered,
      |_| {},
      &self.way.record.tally,
      caught,
    );
    self.after.get_mut().join(after);
    if settled_mark::<G, O, D>(self.way, self.claims, at, mark, caught) {
      let _ = flush_once::<G::Origin, O, D>(self.way, self.heartbeat, self.beat, caught);
    }
    // Empty, and so with nothing allocated: an answer, and an item given up, call for nothing.
    let mut recorded = Vec::new();
    let reply = match own {
      None => {
        self.ledger.handle(Input::Answered(at), &mut recorded);
        Ok(())
      }
      Some(answer) => {
        self.ledger.handle(Input::GivenUp(at), &mut recorded);
        Err(AlreadySettled::new(answer))
      }
    };
    debug_assert!(
      recorded.is_empty(),
      "an answer, and an item given up, are recorded, and call for nothing"
    );
    reply
  }

  /// One step of `emit`: a refusal without a write, one heartbeat write, or one act.
  fn emit_step(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>> {
    let at = emit.at;
    let stage = self.ledger.stage();
    match emit.step {
      EmitStep::Begin => {
        if !self.tail
          && !self.claims.holds(at)
          && let Some(output) = emit.output.take()
        {
          return Stepped::Done(Err(if self.ledger.is_answered(at) {
            EmitError::Answered(output)
          } else {
            EmitError::GivenUp(output)
          }));
        }
        if emit.output.is_some()
          && self
            .filed
            .get(at)
            .is_some_and(|filed| is_lane_closed(self.closed, filed.parent().lane_index()))
        {
          if self
            .heartbeat
            .set(self.beat, Activity::Working, stage, true, false)
            .is_err()
          {
            return Stepped::Done(finish_fenced(emit));
          }
          emit.step = EmitStep::GiveUpClosed;
          return Stepped::Go;
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Emitting, stage, true, true)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::Poll;
        Stepped::Go
      }
      EmitStep::Poll => self.poll_emit_act(cx, emit),
      EmitStep::SentWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::Begin;
        Stepped::Done(Ok(()))
      }
      EmitStep::ClosedWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::GiveUpClosed;
        Stepped::Go
      }
      EmitStep::GiveUpClosed => {
        self.give_up::<O>(at, Unanswered::Displaced(Displacement::Undelivered));
        emit.step = EmitStep::Begin;
        Stepped::Done(match emit.output.take() {
          Some(output) => Err(EmitError::Closed(output)),
          None => Ok(()),
        })
      }
      EmitStep::PanickedWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::GiveUpPanicked;
        Stepped::Go
      }
      EmitStep::GiveUpPanicked => {
        self.give_up::<O>(at, Unanswered::Displaced(Displacement::Undelivered));
        emit.step = EmitStep::Begin;
        Stepped::Done(match emit.output.take() {
          Some(output) => Err(EmitError::GivenUp(output)),
          None => Ok(()),
        })
      }
      EmitStep::StopWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        if emit.output.is_none() {
          emit.step = EmitStep::Begin;
          return Stepped::Done(Ok(()));
        }
        emit.step = EmitStep::GiveUpStopping;
        Stepped::Go
      }
      EmitStep::GiveUpStopping => {
        self.give_up::<O>(at, Unanswered::Stopped(Stopping::Aborting));
        emit.step = EmitStep::Begin;
        Stepped::Done(match emit.output.take() {
          Some(output) => Err(EmitError::Stopping(output)),
          None => Ok(()),
        })
      }
      EmitStep::ClosedCellWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::GiveUpClosedCell;
        Stepped::Go
      }
      EmitStep::GiveUpClosedCell => {
        let outcome = if self.stop.is_raised() {
          Unanswered::Stopped(Stopping::Aborting)
        } else {
          Unanswered::Displaced(Displacement::Undelivered)
        };
        emit.step = EmitStep::Begin;
        match emit.output.take() {
          Some(output) => {
            self.give_up::<O>(at, outcome);
            Stepped::Done(Err(EmitError::GivenUp(output)))
          }
          None => {
            self.give_up::<O>(at, outcome);
            Stepped::Done(Ok(()))
          }
        }
      }
    }
  }

  /// One step of `request`: an immediate refusal without a write, one heartbeat write, or one act.
  fn request_step(&mut self, cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()> {
    let stage = self.ledger.stage();
    match request.take_step() {
      RequestStep::Begin => {
        if self.heartbeat.is_fenced() || self.stop.is_raised() || self.request.is_closed() {
          request.drop_pending(self.caught.get_mut());
          request.finish_withdrawn();
          return Stepped::Done(());
        }
        if let Err(refusal) = request.probe(self.services) {
          request.drop_pending(self.caught.get_mut());
          request.finish_refused(refusal);
          return Stepped::Done(());
        }
        if self.request_dropped.load(Ordering::Relaxed) || self.request.has_parked() {
          if self.request.has_parked() {
            if self
              .heartbeat
              .set(self.beat, Activity::Requesting, stage, true, false)
              .is_err()
            {
              request.drop_pending(self.caught.get_mut());
              request.finish_withdrawn();
              return Stepped::Done(());
            }
            request.set_step(RequestStep::CleanStale);
            return Stepped::Go;
          }
          self.request_dropped.store(false, Ordering::Relaxed);
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Requesting, stage, true, true)
          .is_err()
        {
          request.drop_pending(self.caught.get_mut());
          request.finish_withdrawn();
          return Stepped::Done(());
        }
        request.set_step(RequestStep::StartReserve);
        Stepped::Go
      }
      RequestStep::CleanStale => {
        self.request_dropped.store(false, Ordering::Relaxed);
        if evict_request_cell(self.request, self.caught.get_mut()) {
          request.set_step(RequestStep::CleanStaleWrite);
        } else {
          request.set_step(RequestStep::StopWrite);
        }
        Stepped::Go
      }
      RequestStep::CleanStaleWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
          || self.stop.is_raised()
          || self.request.is_closed()
        {
          request.set_step(RequestStep::StopDrop);
          return Stepped::Go;
        }
        request.set_step(RequestStep::StartReserveWrite);
        Stepped::Go
      }
      RequestStep::StartReserveWrite => {
        if self.stop.is_raised() || self.request.is_closed() {
          request.set_step(RequestStep::StopWrite);
          return Stepped::Go;
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Requesting, stage, true, true)
          .is_err()
        {
          request.set_step(RequestStep::StopWrite);
          return Stepped::Go;
        }
        request.set_step(RequestStep::StartReserve);
        Stepped::Go
      }
      RequestStep::StartReserve => self.start_request_reserve(cx, request, stage),
      RequestStep::ReserveWrite => {
        if self.stop.is_raised() {
          let _ = self
            .heartbeat
            .set(self.beat, Activity::Requesting, stage, true, false);
          request.set_step(RequestStep::StopTake);
          return Stepped::Go;
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Requesting, stage, true, true)
          .is_err()
        {
          request.set_step(RequestStep::StopTake);
          return Stepped::Go;
        }
        request.set_step(RequestStep::PollReserve);
        Stepped::Go
      }
      RequestStep::PollReserve => self.poll_request_reserve(cx, request, stage),
      RequestStep::ReplyWrite => {
        if self.stop.is_raised() {
          let _ = self
            .heartbeat
            .set(self.beat, Activity::Requesting, stage, true, false);
          request.set_step(RequestStep::StopTake);
          return Stepped::Go;
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Requesting, stage, true, true)
          .is_err()
        {
          request.set_step(RequestStep::StopTake);
          return Stepped::Go;
        }
        request.set_step(RequestStep::PollReply);
        Stepped::Go
      }
      RequestStep::PollReply => self.poll_request_reply(cx, request, stage),
      RequestStep::AnsweredWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          request.drop_pending(self.caught.get_mut());
          request.finish_withdrawn();
        }
        Stepped::Done(())
      }
      RequestStep::StopTake => {
        match self.request.take() {
          Taken::Held((ParkedRequest::Reserve(reserve), waker)) => {
            reserve.release(self.caught.get_mut());
            let_go(waker, CallbackKind::Waker, self.caught.get_mut());
          }
          Taken::Held((ParkedRequest::Reply(reply), waker)) => {
            let_go(waker, CallbackKind::Waker, self.caught.get_mut());
            request.stash_reply(reply);
          }
          Taken::Nothing | Taken::Closed => {}
        }
        request.set_step(RequestStep::StopWrite);
        Stepped::Go
      }
      RequestStep::StopWrite => {
        let _ = self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false);
        request.set_step(RequestStep::StopDrop);
        Stepped::Go
      }
      RequestStep::StopDrop => {
        request.drop_pending(self.caught.get_mut());
        request.finish_withdrawn();
        Stepped::Done(())
      }
      RequestStep::RefusedWrite(refusal) => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          request.set_step(RequestStep::StopDrop);
        } else {
          request.set_step(RequestStep::RefusedDrop(refusal));
        }
        Stepped::Go
      }
      RequestStep::RefusedDrop(refusal) => {
        request.drop_pending(self.caught.get_mut());
        request.finish_refused(refusal);
        Stepped::Done(())
      }
    }
  }
}

/// What the `Defect` of a full suspects lane says.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) const SUSPECTS_FULL: &str = "the suspects lane was full";

/// What was said of a loss whose `Fatal` fault's `Display` panicked.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) const FAULT_UNWRITTEN: &str = "the fault's `Display` panicked";

/// What a member's hands are made over: its shares of what the member and its team hold together.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Shares<I, G: Claim, D> {
  /// The generation's claims, which its supervisor's driver closes.
  pub(crate) claims: Arc<Claims<G>>,
  /// The generation's downstream cell.
  pub(crate) downstream: Arc<DownstreamCell<D, G::Origin>>,
  pub(crate) request: Arc<GenRequestCell>,
  pub(crate) services: Arc<ServiceCell>,
  /// The team's blamed fingerprints.
  pub(crate) quarantine: Arc<Quarantine>,
  /// The member's own sender on the team's channel, where a suspect is sent again.
  pub(crate) suspects: Box<dyn Suspects<I, G> + Send>,
  /// Raises the team's flusher.
  pub(crate) flusher: Waker,
  /// The team's late marks: where a `settled` mark goes that finds no clone in the downstream
  /// cell.
  pub(crate) late: Arc<LateMarks<G::Origin>>,
  /// The team's late lends: where the claims go, unsettled, of a batch that the lend brings to
  /// closed claims.
  pub(crate) lends: Arc<LateLends<G>>,
  /// The team's record, which counts the downstream's panics in a row.
  pub(crate) record: Arc<Record>,
  /// The body's `fingerprint`.
  pub(crate) fingerprint: fn(&I) -> Option<Fingerprint>,
}

impl<I, G: Claim, D> Drop for Shares<I, G, D> {
  /// Never unwinds: the member's own sender, the last of which closes the team's channel, which
  /// runs the wakers of whoever waits on it, and the flusher's waker, whose drop is another party's
  /// code, are let go, each under a catch, with nobody to tell; and so wherever the shares go, in
  /// their hands or before they reach them. What they share besides lets go of what it holds
  /// under catches of its own.
  fn drop(&mut self) {
    discard(mem::replace(&mut self.suspects, Box::new(Nowhere)));
    discard(mem::replace(&mut self.flusher, Waker::noop().clone()));
  }
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<I, G: Claim, D> Shares<I, G, D> {
  /// The way below, for `member`: the generation's downstream cell, the team's late marks, its
  /// flusher's waker and its record.
  fn way(&self, member: Member) -> Downward<'_, D, G::Origin> {
    Downward {
      cell: &self.downstream,
      late: &self.late,
      flusher: &self.flusher,
      record: &self.record,
      by: Some(member),
    }
  }
}

/// What a lend does with `guards`, the claims it brought to claims that were closed with
/// `outcome`: none of them becomes a claim of the generation that was reclaimed. They go to the
/// team's late `lends`, unsettled, with that outcome, and the flusher's waker is called after it,
/// under a catch: a round of the flusher settles each so, and tells its `settled` mark. Where the
/// late lends are closed, the team has finished: each is settled here, with that outcome, and no
/// mark. What a waker's call, or a `settle`, panicked with goes into `caught`.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) fn hand_back<G: Claim, D>(
  way: Downward<'_, D, G::Origin>,
  lends: &LateLends<G>,
  guards: &mut Vec<Guarded<G>>,
  outcome: &Unanswered<core::convert::Infallible>,
  caught: &mut Vec<Caught>,
) {
  if lends.hand(guards, outcome) {
    raise_flusher(way, caught);
  } else {
    // Every claim is settled before the first origin is let go.
    let untold: Vec<_> = guards
      .drain(..)
      .map(|guard| {
        let outcome = Outcome::Unanswered(outcome.cast());
        guard.settle_for_mark(outcome, &way.record.tally, true, caught)
      })
      .collect();
    for (owed, after) in untold {
      owed.let_go(caught);
      after.let_go(caught);
    }
  }
}

/// One payload of a turn, with what it is filed under.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
struct Place<I, Origin> {
  item: I,
  filed: Filed<Origin>,
}

/// Where a member's [`Intake`] opens what a take brought: the lists of its hands that a lend fills.
pub(crate) struct Opened<'h, I, G: Claim> {
  member: Member,
  places: &'h mut Vec<Option<Place<I, G::Origin>>>,
  guards: &'h mut Vec<Guarded<G>>,
  lost: &'h mut Option<Arc<LostBatch>>,
  second: &'h mut bool,
}

impl<I, G: Claim> Opened<'_, I, G> {
  /// One item of the turn, with the guard of its claim, which knows where it was first received,
  /// and the member's copy of its origin.
  pub(crate) fn push(&mut self, item: I, guard: Guarded<G>, origin: G::Origin) {
    let first = guard.first();
    debug_assert!(
      first.is_some(),
      "a suspect keeps the place it was first received at"
    );
    let filed = Filed {
      origin,
      first: first.unwrap_or_default(),
      by: Some(self.member),
    };
    self.places.push(Some(Place { item, filed }));
    self.guards.push(guard);
  }

  /// The turn's one item is a suspect of `batch`, which its turn keeps.
  pub(crate) fn suspect(&mut self, batch: Option<Arc<LostBatch>>) {
    *self.lost = batch;
  }

  /// The turn's one item is prepared for the second time.
  pub(crate) fn again(&mut self) {
    *self.second = true;
  }
}

/// A member's hands, for one built state: they own its ledger, and run what it answers over the
/// member's shares. They tell the observer nothing themselves: their holder drains what they
/// caught, and their defects.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Hands<I, G: Claim, D, O> {
  member: Member,
  label: Utf8Bytes,
  ledger: Ledger,
  shares: Shares<I, G, D>,
  /// The kind of the turn in hand.
  kind: TurnKind,
  /// Whether its one item is prepared for the second time.
  second: bool,
  /// A suspect's lost batch, which its turn keeps; or a loss's, which its first `Isolate` makes.
  lost: Option<Arc<LostBatch>>,
  /// What the ledger answered and is not run yet, the next action last.
  actions: Vec<Action>,
  /// The guards of what a take brought, on their way into the claims.
  guards: Vec<Guarded<G>>,
  /// The turn's payloads, each with what it is filed under: by their places in the batch until
  /// the lend, and by their places in the call once it has ended.
  places: Vec<Option<Place<I, G::Origin>>>,
  /// What the last item that a turn worked was filed under, kept as its payloads are let go (at a
  /// non-loss report, or at the turn's end) until the loop hands it to its intake.
  worked: Held<Filed<G::Origin>>,
  /// What the call is lent: its items, and what each is filed under.
  items: Vec<I>,
  filed: Vec<Filed<G::Origin>>,
  /// The loss that the quarantine held against each entry it refuses, by its place in the batch,
  /// in the order of those places. The ledger refuses the entries in that order, so each refusal
  /// takes the front once, and settling a batch costs one step for each entry refused.
  quarantined: VecDeque<(usize, Loss)>,
  /// The fingerprints that this turn read, each with its item's place in the batch, on their way to
  /// the items' claims.
  prints: Vec<(usize, Box<Fingerprint>)>,
  /// The blamed item's place, and its fingerprint, read from its claim at rest: the settle that
  /// blames it quarantines the fingerprint, once it has taken the claim and before it answers.
  blame: Option<(usize, Fingerprint)>,
  /// Whether the settle that blames the turn's item took its claim: whether this member blamed it.
  /// Where the supervisor settled the claim first, nobody did. It decides the `Lost` fact's
  /// `blamed`, and whether its `Explain` spends the lost batch's explanation, whether or not the
  /// item has a fingerprint.
  blamed: bool,
  /// Whether a refusal told a mark, so that the flush is polled once before the call, or before
  /// the turn's end where no call comes.
  marked: bool,
  /// A `Recoverable` fault, shared by each claim the call left; or a `Fatal` one, which nobody
  /// shares, let go after the state's drop.
  fault: Held<std::sync::Arc<G::Fault>>,
  /// What the call panicked with, let go after the state's drop.
  panic: Held<Box<dyn Any + Send>>,
  /// Whether the state was dropped since the last run.
  dropped: bool,
  /// What the call said: a panic's message, or a `Fatal` fault's text.
  reason: Utf8Bytes,
  /// The member's own loss, made where the call ended in one.
  loss: Option<Loss>,
  /// Whether the `Lost` fact is to be sealed with its lost batch.
  explain: bool,
  caught: Vec<Caught>,
  /// What the settles of this turn's items left to be finished at its boundary.
  after: After<G::Origin>,
  /// Why the turn's stream is interrupted at its boundary, where it is: the first cause stands.
  cause: Option<Displacement>,
  defects: Vec<Defect>,
  output: PhantomData<fn() -> O>,
}

/// What a lend did with what a take brought.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lent {
  /// The claims were lent: a turn begins.
  Turn,
  /// Nothing came to lend: a take of nothing, or of a wake token alone.
  Nothing,
  /// The claims were closed: none of what the take brought became a claim of this generation's.
  /// Each went to the team's late lends, unsettled, with the outcome that closed the claims, for
  /// the flusher to settle so, and to tell; or, where the team has finished, it was settled so at
  /// the lend, with no mark.
  Closed,
}

/// How the body's call ended. What it holds of the caller's is held until the hands take it in,
/// so that an end dropped with it lets it go under a catch.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) enum Ended<F> {
  /// It returned, with the body's own words.
  Returned(Held<Result<(), Fault<F>>>),
  /// It panicked, with this payload.
  Panicked(Held<Box<dyn Any + Send>>),
  /// A `prepare` returned, and the state stands: with a value, where `whole`, or with a fault. The
  /// member's intake has either, for the item's `advance`.
  Made {
    /// Whether the body said `Ok`.
    whole: bool,
  },
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<F> Ended<F> {
  /// The end of a call that returned `returned`.
  pub(crate) const fn returned(returned: Result<(), Fault<F>>) -> Self {
    Self::Returned(Held::new(returned))
  }

  /// The end of a call that panicked with `payload`.
  pub(crate) const fn panicked(payload: Box<dyn Any + Send>) -> Self {
    Self::Panicked(Held::new(payload))
  }
}

/// What one run of the hands did.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
#[derive(Debug)]
pub(crate) enum Ran {
  /// One action ran: run again.
  More,
  /// What is left was lent: the body is called now.
  Call,
  /// The body's state is dropped now, under a catch.
  DropState,
  /// This fact is the member's to send, once it is sealed.
  Report(Unsealed),
  /// The member ends.
  Exit,
  /// The turn's item goes back into its stream's window: with what its `prepare` made, or, with
  /// `prepared` false, to be prepared once more.
  Rest {
    /// Whether its `prepare` returned.
    prepared: bool,
  },
  /// Nothing is left of this turn.
  Done,
  /// A heartbeat write inside the hands met the fence: the member lets go at once.
  Fenced,
}

/// A fact that waits for its member's last write.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Unsealed {
  fact: Fact,
  /// A suspect's lost batch, where its loss explains that batch's.
  batch: Option<Arc<LostBatch>>,
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl Unsealed {
  /// The fact, sealed. A `Lost` fact that follows an `Explain` explains its lost batch's loss where
  /// it is the first of that batch to be blamed alone: so it is sealed after the member's last
  /// write, and an explanation is spent only where it is told.
  pub(crate) fn seal(self) -> Fact {
    let Self { mut fact, batch } = self;
    if let Fact::Lost { explains, .. } = &mut fact
      && let Some(batch) = batch
      && batch.explain()
    {
      *explains = Some(batch.member());
    }
    fact
  }
}

impl fmt::Debug for Unsealed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Unsealed")
      .field("fact", &self.fact)
      .finish_non_exhaustive()
  }
}

/// Whether the caller of the claim at `at` let go of it, read as a turn's door reads it: outside
/// the claims' lock, and `true` only where the claim is still unsettled after the reading, since a
/// settlement by the supervisor during the reading comes first. An `is_withdrawn` that panics
/// reads `false`; what it panicked with goes into `caught`, as does what a `settle` panicked with
/// where the reading made one, each under its call's name. A claim that the reading settled, since
/// it came back to closed claims, owes its `settled` mark to the team, through `way`, and what its
/// stream left to be finished goes to `owes`.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
fn withdrawn<G: Claim, O, D: Downstream<G::Origin, O>>(
  claims: &Claims<G>,
  way: Downward<'_, D, G::Origin>,
  at: usize,
  owes: impl FnOnce(After<G::Origin>),
  caught: &mut Vec<Caught>,
) -> bool {
  // The closure reads through the claims' own door, which brings the claim back on an unwind.
  let read = catch_unwind(AssertUnwindSafe(|| {
    claims.read(
      at,
      &way.record.tally,
      caught,
      |owed, after, caught| {
        owes(after);
        owe::<G::Origin, O, D>(way, owed, caught);
      },
      G::is_withdrawn,
    )
  }));
  match read {
    Ok(withdrawn) => withdrawn == Some(true) && claims.holds(at),
    Err(payload) => {
      caught.push(Caught::new(CallbackKind::IsWithdrawn, payload));
      false
    }
  }
}

/// `item`'s fingerprint, as `read` answers it, under a catch. One that panics reads as none, and
/// what it panicked with goes into `caught`, as a `Fingerprint`.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
fn read_fingerprint<I>(
  read: fn(&I) -> Option<Fingerprint>,
  item: &I,
  caught: &mut Vec<Caught>,
) -> Option<Fingerprint> {
  // The closure reads the item, and writes nothing of the crate's.
  match catch_unwind(AssertUnwindSafe(|| read(item))) {
    Ok(fingerprint) => fingerprint,
    Err(payload) => {
      caught.push(Caught::new(CallbackKind::Fingerprint, payload));
      None
    }
  }
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<I, G: Claim, D: Downstream<G::Origin, O>, O> Hands<I, G, D, O>
where
  G::Fault: fmt::Display,
{
  /// The hands of `member`'s state, of the team `label`, over `shares`: from here on a blame that
  /// closes the member's claims has the team's quarantine.
  pub(crate) fn new(member: Member, label: Utf8Bytes, shares: Shares<I, G, D>) -> Self {
    shares.claims.blame_into(Arc::clone(&shares.quarantine));
    Self {
      member,
      label,
      ledger: Ledger::new(member),
      shares,
      kind: TurnKind::Fresh,
      second: false,
      lost: None,
      actions: Vec::new(),
      guards: Vec::new(),
      places: Vec::new(),
      worked: Held::empty(),
      items: Vec::new(),
      filed: Vec::new(),
      quarantined: VecDeque::new(),
      prints: Vec::new(),
      blame: None,
      blamed: false,
      marked: false,
      fault: Held::empty(),
      panic: Held::empty(),
      dropped: false,
      reason: Utf8Bytes::new(),
      loss: None,
      explain: false,
      caught: Vec::new(),
      after: After::default(),
      cause: None,
      defects: Vec::new(),
      output: PhantomData,
    }
  }

  /// The lend: `open` opens what a take brought, and answers the kind of its turn; and its claims
  /// rest in the member's claims. It runs the crate's own lines alone, with no code of a caller's,
  /// but where the claims were closed, which the claims' lend reads under their lock, where their
  /// close writes it.
  ///
  /// Then none of what the take brought becomes a claim of this generation's: the take may have
  /// come after the reclaim, out of a receive that was out of its cell, and this member may never
  /// come back. Each claim goes to the team's late lends, unsettled, with the outcome that closed
  /// the claims, and the flusher's waker is called after it: a round of the flusher settles each
  /// so, and tells its `settled` mark. Where the team has finished, and its late lends are closed,
  /// each is settled here, with that outcome, and no mark. Each payload, and the member's copy of
  /// each origin, is let go under a catch.
  pub(crate) fn lend(&mut self, open: impl FnOnce(&mut Opened<'_, I, G>) -> TurnKind) -> Lent {
    debug_assert!(
      self.places.is_empty() && self.actions.is_empty() && self.items.is_empty(),
      "a take is lent once the turn before it is done"
    );
    self.kind = open(&mut Opened {
      member: self.member,
      places: &mut self.places,
      guards: &mut self.guards,
      lost: &mut self.lost,
      second: &mut self.second,
    });
    if self.guards.is_empty() {
      return Lent::Nothing;
    }
    let Some(outcome) = self.shares.claims.lend(&mut self.guards) else {
      return Lent::Turn;
    };
    hand_back(
      self.shares.way(self.member),
      &self.shares.lends,
      &mut self.guards,
      &outcome,
      &mut self.caught,
    );
    self.let_go_of_places(None);
    Lent::Closed
  }

  /// Reads what stands against each entry: whether its caller let go; and then the loss that the
  /// quarantine holds against its fingerprint, kept in the order of the entries' places. Then the
  /// ledger is told that the turn began.
  ///
  /// The item's first turn reads its fingerprint, whether the quarantine holds anything or not, and
  /// puts it with the item's claim. From then on it is the claim's: in a suspect's turn, and where
  /// the item is blamed, be it by a team whose member never comes back from this turn's call.
  ///
  /// Nothing is read against an item that a `prepare` began on already: from then on the team works
  /// it to its end, and its body asks by itself whether its caller let go.
  pub(crate) fn begin(&mut self) {
    let reads = self.kind != TurnKind::Advance && !self.second;
    let first = self.kind != TurnKind::Suspect && self.shares.quarantine.remembers();
    let watched = !self.shares.quarantine.is_empty();
    let mut entries = Vec::with_capacity(self.places.len());
    for at in 0..self.places.len() {
      let against = if !reads {
        None
      } else if withdrawn::<G, O, D>(
        &self.shares.claims,
        self.shares.way(self.member),
        at,
        |after| self.after.join(after),
        &mut self.caught,
      ) {
        Some(OutcomeKind::Withdrawn)
      } else if let Some(loss) = self.blamed(at, first, watched) {
        self.quarantined.push_back((at, loss));
        Some(OutcomeKind::Quarantined)
      } else {
        None
      };
      entries.push(against);
    }
    if !self.prints.is_empty() {
      self.shares.claims.keep_prints(&mut self.prints);
    }
    self.handle(Input::Began {
      kind: self.kind,
      second: self.second,
      entries,
    });
  }

  /// Runs the next action that the ledger answered. A one-shot flush after refusals runs under
  /// `Emitting`, through `heartbeat` and `beat`.
  pub(crate) fn run(&mut self, heartbeat: &Heartbeat, beat: &Beat) -> Ran {
    if mem::take(&mut self.dropped) {
      if let Some(payload) = self.panic.take() {
        let_go(payload, CallbackKind::Drop, &mut self.caught);
      }
      if let Some(fault) = self.fault.take() {
        let_go(fault, CallbackKind::Drop, &mut self.caught);
      }
    }
    let Some(action) = self.actions.pop() else {
      return self.done(heartbeat, beat);
    };
    match action {
      Action::Refuse(at, why) => {
        self.refuse(at, why);
        Ran::More
      }
      Action::Lend => {
        if self.lend_to_the_call(heartbeat, beat).is_err() {
          Ran::Fenced
        } else {
          Ran::Call
        }
      }
      Action::Settle(at, kind) => {
        self.settle(at, kind);
        Ran::More
      }
      Action::Quarantine(at) => {
        self.quarantine(at);
        Ran::More
      }
      // The lost item of a `prepare` goes to no lane of suspects: it waits in its stream's window.
      Action::Isolate(_) if self.kind == TurnKind::Prepare => Ran::Rest { prepared: false },
      Action::Isolate(at) => {
        self.isolate(at);
        Ran::More
      }
      Action::DropState => {
        self.dropped = true;
        Ran::DropState
      }
      Action::Explain => {
        // Only a member that blamed its item explains: one whose claim the supervisor settled
        // first blamed nothing, and leaves the batch's explanation to a suspect that is blamed.
        self.explain = self.blamed;
        Ran::More
      }
      Action::Report(fact) => Ran::Report(self.report(fact)),
      Action::Exit => Ran::Exit,
      Action::Rest => Ran::Rest { prepared: true },
      // The refusal before an `Interrupt` noted its cause, with the loss that quarantined the item:
      // the boundary interrupts the stream.
      Action::Interrupt(_) => {
        debug_assert!(
          self.kind.in_a_stream(),
          "a pooled turn is never interrupted"
        );
        Ran::More
      }
    }
  }

  /// The stage of the turn in hand: what a heartbeat names, inside its call and behind a lost one.
  pub(crate) const fn stage(&self) -> Stage {
    self.kind.stage()
  }

  /// The turn's one item leaves these hands unsettled. Its `requeued` is told first, with the claim
  /// at rest, so that a mark that never returns leaves the claim where the supervisor settles it;
  /// then the claim is taken.
  ///
  /// None: the supervisor has closed the claims, and what stood there reads its outcome. A mark
  /// that found no clone keeps nobody: a `prepare` has no door that could have taken the clone out,
  /// so the item's `begun` found none either.
  pub(crate) fn requeue(&mut self) -> Option<Kept<I, G>> {
    let place = self.places.first()?.as_ref()?;
    if !self.shares.claims.holds(0) {
      return None;
    }
    let marked = mark::<G::Origin, O, D>(
      self.shares.way(self.member),
      Mark::Requeued,
      Some(place.filed.first),
      || place.filed.parent(),
      &mut self.caught,
    );
    if matches!(marked, Marked::Closed) {
      return None;
    }
    let claim = self.shares.claims.take(0)?;
    let Place { item, filed } = self.places.first_mut().and_then(Option::take)?;
    Some((item, claim, filed.origin))
  }

  /// The turn's items, and its doors, for one call into the body. What a caller's code panicked
  /// with at the doors comes back to the hands, an unwind out of `call` too.
  pub(crate) fn with_doors<R>(
    &mut self,
    state: DoorState<'_>,
    call: impl FnOnce(&[I], &mut MemberDoors<'_, G, D>) -> R,
  ) -> R {
    let mut doors = Drained {
      doors: MemberDoors::new(
        &mut self.ledger,
        &self.shares.claims,
        self.shares.way(self.member),
        &self.filed,
        state,
      ),
      into: &mut self.caught,
      after: &mut self.after,
      cause: &mut self.cause,
    };
    call(self.items.as_slice(), &mut doors.doors)
  }

  /// The body is not called: the state of the turn's stream could not be made. The turn's one item
  /// is settled `Unopened`, with its mark, and so is its stream interrupted at the boundary. Its
  /// payload goes back to its place, as [`conclude`](Self::conclude) puts it. The ledger is told
  /// that the team gave the item up, and then of a call that returned: nothing is left, nobody is
  /// blamed, and no recovery is told.
  pub(crate) fn unopened(&mut self) {
    self.back_to_their_places();
    if let Some(claim) = self.shares.claims.take(0) {
      let Settlement {
        mark, own, after, ..
      } = self.shares.claims.settle_taken(
        0,
        claim,
        Unanswered::Displaced(Displacement::Unopened),
        Outcome::Unanswered,
        |_| {},
        &self.shares.record.tally,
        &mut self.caught,
      );
      self.after.join(after);
      settled_mark::<G, O, D>(
        self.shares.way(self.member),
        &self.shares.claims,
        0,
        mark,
        &mut self.caught,
      );
      if let Some(own) = own {
        let_go(own, CallbackKind::Drop, &mut self.caught);
      }
    }
    note(&mut self.cause, Displacement::Unopened);
    self.handle(Input::GivenUp(0));
    self.handle(Input::CallReturned(Err(Fault::Recoverable(()))));
  }

  /// What the call was lent goes back to its places: each payload, with what it is filed under.
  fn back_to_their_places(&mut self) {
    let filed = self.filed.drain(..);
    self.places.extend(
      self
        .items
        .drain(..)
        .zip(filed)
        .map(|(item, filed)| Some(Place { item, filed })),
    );
  }

  /// Whether the turn's one item ends its stream.
  fn is_last(&self) -> bool {
    self.filed.first().is_some_and(|filed| filed.first.last)
  }

  /// Finishes what the settles of this turn left, as a member does at its boundary; and answers the
  /// runner that did, for what follows, with the cause that the turn's stream is interrupted for.
  fn finish<'a>(
    &'a mut self,
    heartbeat: &'a Heartbeat,
    beat: &'a Beat,
  ) -> (Option<Displacement>, OnMember<'a, G, D, O>) {
    let cause = self.cause.take();
    let after = mem::take(&mut self.after);
    let mut acts = self.acts(heartbeat, beat);
    after.finish::<G>(&mut acts);
    (cause, acts)
  }

  /// How this member finishes what an act of its team's table leaves.
  fn acts<'a>(&'a mut self, heartbeat: &'a Heartbeat, beat: &'a Beat) -> OnMember<'a, G, D, O> {
    OnMember {
      way: self.shares.way(self.member),
      lends: &self.shares.lends,
      heartbeat,
      beat,
      caught: &mut self.caught,
      output: PhantomData,
    }
  }

  /// Leaves what the settles of this turn left to the team, as a member does that lets go: the
  /// flusher tells and settles it.
  fn leave(&mut self) {
    let after = mem::take(&mut self.after);
    after.finish::<G>(&mut acts::OnCaller {
      late: &self.shares.late,
      lends: &self.shares.lends,
      flusher: &self.shares.flusher,
      caught: &mut self.caught,
    });
  }

  /// The call ended so: the ledger is told, and what it answers waits to be run. Where it answers a
  /// loss, the member's own `Loss` is made now, before any action runs, from the five values its
  /// supervisor makes its own from: the label, the member, the kind, what the turn left, and what
  /// was said.
  ///
  /// What a `Fatal` fault said is its `Display`, read under a catch. One that panics says
  /// [`FAULT_UNWRITTEN`], and its panic is kept as a `Display`'s. The loss goes on as declared.
  pub(crate) fn conclude(&mut self, ended: Ended<G::Fault>) {
    self.back_to_their_places();
    let ended = match ended {
      Ended::Returned(returned) => Ok(returned.into_inner()),
      Ended::Panicked(payload) => Err(payload),
      Ended::Made { whole } => {
        // The fault is the item's `advance`'s to read: no claim takes a share of it.
        let returned = if whole {
          Ok(())
        } else {
          Err(Fault::Recoverable(()))
        };
        self.handle(Input::CallReturned(returned));
        return;
      }
    };
    let input = match ended {
      Ok(None | Some(Ok(()))) => Input::CallReturned(Ok(())),
      Ok(Some(Err(Fault::Recoverable(fault)))) => {
        self.fault = Held::new(std::sync::Arc::new(fault));
        Input::CallReturned(Err(Fault::Recoverable(())))
      }
      Ok(Some(Err(Fault::Fatal(fault)))) => {
        // The closure reads the fault, which stays the hands' to let go, and writes nothing of the
        // crate's: a `Display` that panics costs the loss its text, and nothing else.
        self.reason = match catch_unwind(AssertUnwindSafe(|| fault.to_string())) {
          Ok(text) => Utf8Bytes::from(text),
          Err(payload) => {
            self
              .caught
              .push(Caught::new(CallbackKind::Display, payload));
            Utf8Bytes::from_static(FAULT_UNWRITTEN)
          }
        };
        // It goes after the state's drop, as a panic's payload does: every claim that the call
        // left is settled by then.
        self.fault = Held::new(std::sync::Arc::new(fault));
        Input::CallReturned(Err(Fault::Fatal(())))
      }
      Err(payload) => {
        self.reason = payload
          .get()
          .map_or_else(Utf8Bytes::default, |payload| message(&**payload));
        self.panic = payload;
        Input::Panicked
      }
    };
    self.handle(input);
    for action in &self.actions {
      if let Action::Report(Fact::Lost { kind, left, .. }) = action {
        self.loss = Some(Loss::new(
          self.label.clone(),
          self.member,
          *kind,
          *left,
          self.reason.clone(),
        ));
      }
    }
  }

  /// A `finish` panicked with `payload`: the member's state is lost, with nothing in hand. No turn is
  /// in flight, so the ledger is not asked. What follows is what follows a call's loss: the state's
  /// drop, the payload's, the report, the end.
  pub(crate) fn finish_panicked(&mut self, payload: Held<Box<dyn Any + Send>>) {
    self.reason = payload
      .get()
      .map_or_else(Utf8Bytes::default, |payload| message(&**payload));
    self.panic = payload;
    let lost = Fact::Lost {
      member: self.member,
      kind: LossKind::Panicked,
      turn: TurnKind::Fresh,
      left: 0,
      blamed: false,
      explains: None,
      reason: Utf8Bytes::new(),
    };
    // The next action stands last.
    self.actions = vec![Action::Exit, Action::Report(lost), Action::DropState];
  }

  /// One poll of the flush that follows a turn that returned: the clone is out for one poll of
  /// `poll_flush`, under a catch, and goes back with the waker it came out with, as `flush_once`
  /// puts it back. A flush lets no wait go: a clone that a door left its wait in, where the body
  /// dropped that door while it was pending or caught the panic of its `poll_ready`, comes back as
  /// one that a wait may be pending in, and the next item's first door changes it for a fresh one.
  /// Its member parks on a `Pending`: the waker of `cx` rests in the cell with the clone, in the
  /// same hold as the put, so that a reclaim's close after it wakes the member; a waiter there
  /// that wakes it already stays, and nothing is cloned.
  pub(crate) fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    match Out::flushing(self.shares.way(self.member), cx.waker()) {
      Taken::Held((out, parks)) => match flush::<G::Origin, O, D>(out, cx, parks, &mut self.caught)
      {
        Flushed::Ready | Flushed::Closed => Poll::Ready(()),
        Flushed::Pending => Poll::Pending,
      },
      Taken::Nothing | Taken::Closed => Poll::Ready(()),
    }
  }

  /// What a caller's own code panicked with at these hands, and at their doors, since the last
  /// call, each under the name of its call.
  pub(crate) fn caught(&mut self) -> Vec<Caught> {
    mem::take(&mut self.caught)
  }

  /// The defects of the crate's own that the hands met since the last call.
  pub(crate) fn defects(&mut self) -> Vec<Defect> {
    mem::take(&mut self.defects)
  }

  /// Tells the ledger `input`, and keeps what it answers to be run, the next action last.
  fn handle(&mut self, input: Input) {
    debug_assert!(
      self.actions.is_empty(),
      "the ledger is told an input once what it answered before has run"
    );
    self.ledger.handle(input, &mut self.actions);
    self.actions.reverse();
  }

  /// The loss that the quarantine holds against the fingerprint of the item at `at`, where it has
  /// one. `first`: it is the item's first turn, which reads that fingerprint, and keeps it. Else the
  /// item's claim has it, where one was read. `watched`: the quarantine holds something.
  fn blamed(&mut self, at: usize, first: bool, watched: bool) -> Option<Loss> {
    let fingerprint = if first {
      let place = self.places.get(at)?.as_ref()?;
      let read = read_fingerprint(self.shares.fingerprint, &place.item, &mut self.caught)?;
      self.prints.push((at, Box::new(read)));
      read
    } else if watched {
      self.shares.claims.fingerprint(at)?
    } else {
      return None;
    };
    if watched {
      self.shares.quarantine.blamed(&fingerprint)
    } else {
      None
    }
  }

  /// A refusal: the claim at `at`, where it is still there, is settled so, and then its `settled`
  /// mark is told, or owed to the team where the cell holds no clone; its payload is let go under a
  /// catch.
  fn refuse(&mut self, at: usize, why: OutcomeKind) {
    let place = self.places.get_mut(at).and_then(Option::take);
    let outcome = match why {
      OutcomeKind::Withdrawn => Some(Unanswered::Withdrawn),
      OutcomeKind::Quarantined => {
        let next = self.quarantined.pop_front();
        debug_assert!(
          next.as_ref().is_some_and(|(refused, _)| *refused == at),
          "the ledger refuses the quarantined entries in the order of their places"
        );
        next
          .filter(|(refused, _)| *refused == at)
          .map(|(_, loss)| Unanswered::Quarantined(loss))
      }
      OutcomeKind::Answered
      | OutcomeKind::Blamed
      | OutcomeKind::Displaced
      | OutcomeKind::Faulted
      | OutcomeKind::Forgotten
      | OutcomeKind::Stranded
      | OutcomeKind::Stopped
      | OutcomeKind::Dropped => None,
    };
    debug_assert!(
      outcome.is_some(),
      "an entry is refused as withdrawn, or as quarantined by a loss the quarantine held"
    );
    if self.kind.in_a_stream() {
      match &outcome {
        Some(Unanswered::Withdrawn) => note(&mut self.cause, Displacement::Withdrawn),
        Some(Unanswered::Quarantined(loss)) => {
          note(&mut self.cause, Displacement::Quarantined(loss.clone()));
        }
        _ => {}
      }
    }
    if let Some(outcome) = outcome
      && let Some(claim) = self.shares.claims.take(at)
    {
      let Settlement {
        mark, own, after, ..
      } = self.shares.claims.settle_taken(
        at,
        claim,
        outcome,
        Outcome::Unanswered,
        |_| {},
        &self.shares.record.tally,
        &mut self.caught,
      );
      self.after.join(after);
      self.marked |= settled_mark::<G, O, D>(
        self.shares.way(self.member),
        &self.shares.claims,
        at,
        mark,
        &mut self.caught,
      );
      if let Some(own) = own {
        let_go(own, CallbackKind::Drop, &mut self.caught);
      }
    }
    if let Some(place) = place {
      self.let_go_of(place);
    }
  }

  /// The lend to the call, once the refusals are done: the flush their marks called for; the
  /// claims, the payloads and what each is filed under, compacted to the places of the call; and a
  /// `begun` mark for each item lent, in order. A flush write that meets the fence stops before
  /// compaction or any `begun` mark.
  fn lend_to_the_call(&mut self, heartbeat: &Heartbeat, beat: &Beat) -> Result<(), Fenced> {
    if mem::take(&mut self.marked) {
      flush_once::<G::Origin, O, D>(
        self.shares.way(self.member),
        heartbeat,
        beat,
        &mut self.caught,
      )?;
    }
    self.shares.claims.compact();
    for place in self.places.drain(..).flatten() {
      self.items.push(place.item);
      self.filed.push(place.filed);
    }
    for filed in &self.filed {
      mark::<G::Origin, O, D>(
        self.shares.way(self.member),
        Mark::Begun,
        Some(filed.first),
        || filed.parent(),
        &mut self.caught,
      );
    }
    Ok(())
  }

  /// What the ledger's `kind` settles a claim with, after the call. `None` for a kind it never
  /// settles a claim with there.
  fn outcome(&self, kind: OutcomeKind) -> Option<Unanswered<G::Fault>> {
    let outcome = match kind {
      OutcomeKind::Forgotten => Some(Unanswered::Forgotten),
      OutcomeKind::Faulted => self
        .fault
        .get()
        .map(|fault| Unanswered::Faulted(std::sync::Arc::clone(fault))),
      OutcomeKind::Blamed => self.loss.clone().map(Unanswered::Blamed),
      OutcomeKind::Displaced => self
        .loss
        .clone()
        .map(|loss| Unanswered::Displaced(Displacement::Lost(loss))),
      OutcomeKind::Answered
      | OutcomeKind::Quarantined
      | OutcomeKind::Withdrawn
      | OutcomeKind::Stranded
      | OutcomeKind::Stopped
      | OutcomeKind::Dropped => None,
    };
    debug_assert!(
      outcome.is_some(),
      "the ledger settles a claim with an outcome the hands can name"
    );
    outcome
  }

  /// The claim at `at`, where it is still there, is settled so, and then its `settled` mark is
  /// told, or owed to the team where the cell holds no clone. One that the claims no longer hold
  /// was settled by the supervisor: nothing is told.
  ///
  /// A blame rests on the take, and on the one reading that decides the claim's outcome. A settle
  /// that blames its item, finds its claim, and reads the claims open, records that this member
  /// blamed the item, and quarantines its fingerprint, where it has one, between that reading and
  /// the answer: so a caller that reads `Blamed` finds the content quarantined already. Where the
  /// supervisor settled the claim first, or closed the claims after the take, its outcome stands,
  /// and nobody blamed the item: nothing is quarantined, the loss's fact names no blame, and its
  /// `Explain` spends nothing.
  fn settle(&mut self, at: usize, kind: OutcomeKind) {
    let blame = self.blame.take_if(|(blamed, _)| *blamed == at);
    let Some(outcome) = self.outcome(kind) else {
      return;
    };
    let Some(claim) = self.shares.claims.take(at) else {
      return;
    };
    let quarantine = &self.shares.quarantine;
    let loss = &self.loss;
    let blamed = &mut self.blamed;
    let Settlement {
      mark, own, after, ..
    } = self.shares.claims.settle_taken(
      at,
      claim,
      outcome,
      Outcome::Unanswered,
      |_| {
        if kind == OutcomeKind::Blamed {
          *blamed = true;
          if let Some((_, fingerprint)) = blame
            && let Some(loss) = loss
          {
            quarantine.add(fingerprint, loss.clone());
          }
        }
      },
      &self.shares.record.tally,
      &mut self.caught,
    );
    self.after.join(after);
    settled_mark::<G, O, D>(
      self.shares.way(self.member),
      &self.shares.claims,
      at,
      mark,
      &mut self.caught,
    );
    if let Some(own) = own {
      let_go(own, CallbackKind::Drop, &mut self.caught);
    }
  }

  /// The blamed item's fingerprint, as its claim at rest has it, kept for the settle that blames it.
  fn quarantine(&mut self, at: usize) {
    let fingerprint = self.shares.claims.fingerprint(at);
    self.blame = fingerprint.map(|fingerprint| (at, fingerprint));
  }

  /// The item at `at` is asked again, alone, and only where its `requeued` mark was told. The mark
  /// is told first, with the claim at rest, so that a mark that never returns leaves the claim
  /// where the supervisor settles it. Then the claim is taken, and sent again with its payload, the
  /// member's copy of its origin, and the loss's one lost batch. A suspect that is handed back
  /// reads `Displaced`, with its `settled` mark; where its lane was full, the hands keep a
  /// `Defect`.
  ///
  /// Where the mark found no clone, the suspect is not sent again: an item queued with no
  /// `requeued` reads below as one in a member's hands for good. Where the cell is closed, the
  /// claim stays at rest, and the reclaim that closed the cell settles it. Where the cell was
  /// vacated, the claim is settled `Displaced`, as a suspect that was handed back is, and its
  /// `settled` mark is owed to the team.
  fn isolate(&mut self, at: usize) {
    if !self.shares.claims.holds(at) {
      return;
    }
    let marked = match self.places.get(at) {
      Some(Some(place)) => mark::<G::Origin, O, D>(
        self.shares.way(self.member),
        Mark::Requeued,
        Some(place.filed.first),
        || place.filed.parent(),
        &mut self.caught,
      ),
      // No payload rests at `at`: the take below reads it again, as the defect it is.
      Some(None) | None => Marked::Told,
    };
    match marked {
      Marked::Told => {}
      Marked::Closed => return,
      Marked::NoClone => {
        self.settle(at, OutcomeKind::Displaced);
        return;
      }
    }
    let Some(claim) = self.shares.claims.take(at) else {
      return;
    };
    let place = self.places.get_mut(at).and_then(Option::take);
    debug_assert!(place.is_some(), "a claim lent to the call has its place");
    let Some(Place { item, filed }) = place else {
      return;
    };
    let member = self.member;
    let batch = Arc::clone(
      self
        .lost
        .get_or_insert_with(|| Arc::new(LostBatch::new(member))),
    );
    let Filed { origin, .. } = filed;
    let envelope = Envelope::suspect(item, claim, origin, batch);
    let suspects = &self.shares.suspects;
    // A send runs the wakers of whoever it wakes, which are not the crate's own code.
    let sent = catch_unwind(AssertUnwindSafe(|| suspects.resend(envelope)));
    let Unsent { envelope, full } = match sent {
      Ok(Ok(())) => return,
      Ok(Err(unsent)) => unsent,
      Err(payload) => {
        self.caught.push(Caught::new(CallbackKind::Waker, payload));
        return;
      }
    };
    let (item, claim, origin) = envelope.open();
    if let Some(loss) = self.loss.clone() {
      let displaced = Unanswered::Displaced(Displacement::Lost(loss));
      let Settlement {
        mark, own, after, ..
      } = self.shares.claims.settle_taken(
        at,
        claim,
        displaced,
        Outcome::Unanswered,
        |_| {},
        &self.shares.record.tally,
        &mut self.caught,
      );
      self.after.join(after);
      settled_mark::<G, O, D>(
        self.shares.way(self.member),
        &self.shares.claims,
        at,
        mark,
        &mut self.caught,
      );
      if let Some(own) = own {
        let_go(own, CallbackKind::Drop, &mut self.caught);
      }
    }
    let_go(item, CallbackKind::Drop, &mut self.caught);
    let_go(origin, CallbackKind::Drop, &mut self.caught);
    if full {
      self.defects.push(Defect::new(SUSPECTS_FULL));
    }
  }

  /// The fact to report: every payload that is left is let go first. A `Lost` fact keeps nothing
  /// of what the turn worked, and is given what was said and whether this member blamed its item;
  /// any other fact (such as `Recovered`) keeps what the last item that was worked is filed under
  /// in `worked`, for the loop to hand to its intake at the turn's end.
  fn report(&mut self, mut fact: Fact) -> Unsealed {
    if let Fact::Lost { reason, blamed, .. } = &mut fact {
      self.let_go_of_places(None);
      *reason = self.reason.clone();
      // The ledger names a blame wherever it settles one item `Blamed`: it is this member's only
      // where that settle found the claim.
      *blamed = mem::take(&mut self.blamed);
    } else {
      self.let_go_keeping_last();
    }
    let batch = if mem::take(&mut self.explain) {
      self.lost.clone()
    } else {
      None
    };
    Unsealed { fact, batch }
  }

  /// Nothing is left of the turn: where every entry was refused, the flush their marks called for
  /// is polled now; every payload left is let go, and so is a fault that no claim took. What the
  /// last item that was worked is filed under is kept in `worked`, for the loop to hand to its
  /// intake; where a non-loss `report` already let the payloads go, no place is left and `worked`
  /// stands as it put it.
  fn done(&mut self, heartbeat: &Heartbeat, beat: &Beat) -> Ran {
    let fenced = mem::take(&mut self.marked)
      && flush_once::<G::Origin, O, D>(
        self.shares.way(self.member),
        heartbeat,
        beat,
        &mut self.caught,
      )
      .is_err();
    self.let_go_keeping_last();
    if let Some(fault) = self.fault.take() {
      let_go(fault, CallbackKind::Drop, &mut self.caught);
    }
    self.quarantined.clear();
    self.blame = None;
    self.blamed = false;
    self.loss = None;
    self.reason = Utf8Bytes::new();
    self.explain = false;
    self.lost = None;
    self.kind = TurnKind::Fresh;
    self.second = false;
    if fenced { Ran::Fenced } else { Ran::Done }
  }

  /// Lets one payload go, and the member's copy of its origin, each under a catch of its own.
  fn let_go_of(&mut self, place: Place<I, G::Origin>) {
    let Place { item, filed } = place;
    let_go(item, CallbackKind::Drop, &mut self.caught);
    filed.let_go(&mut self.caught);
  }

  /// Lets every payload that is left go, and keeps what the last item among them was filed under
  /// in `worked`, for the loop to hand to its intake at the turn's end: an item that was refused
  /// has left its place, and each one that is left was lent to a call that returned. Where no
  /// place holds an item, `worked` is left as it is.
  fn let_go_keeping_last(&mut self) {
    let last = self.places.iter().rposition(Option::is_some);
    if let Some(filed) = self.let_go_of_places(last) {
      let before = self.worked.replace(filed);
      debug_assert!(before.is_none(), "the loop takes it at each turn's end");
    }
  }

  /// Lets every payload that is left go, and the member's copy of its origin, each under a catch of
  /// its own; but what the item at `keep` was filed under is answered.
  fn let_go_of_places(&mut self, keep: Option<usize>) -> Option<Filed<G::Origin>> {
    let mut kept = None;
    for (at, place) in self.places.drain(..).enumerate() {
      let Some(Place { item, filed }) = place else {
        continue;
      };
      let_go(item, CallbackKind::Drop, &mut self.caught);
      if keep == Some(at) {
        kept = Some(filed);
      } else {
        filed.let_go(&mut self.caught);
      }
    }
    kept
  }
}

impl<I, G: Claim, D, O> Drop for Hands<I, G, D, O> {
  /// Never unwinds: what the hands still hold of a caller's is let go, each under a catch, with
  /// nobody to tell. Their shares let go of what they hold in their own drop.
  fn drop(&mut self) {
    for Place { item, filed } in self.places.drain(..).flatten() {
      discard(item);
      discard(filed.origin);
    }
    self.items.drain(..).for_each(discard);
    for filed in self.filed.drain(..) {
      discard(filed.origin);
    }
    if let Some(fault) = self.fault.take() {
      discard(fault);
    }
    if let Some(payload) = self.panic.take() {
      dispose(payload);
    }
    for caught in self.caught.drain(..) {
      dispose(caught.into_payload());
    }
  }
}

/// What the hands hold in the place of their member's sender once they let it go, and what a keyed
/// team's hold from the start: it sends nothing, and hands each suspect back as a closed channel
/// does.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Nowhere;

impl<I, G: Claim> Suspects<I, G> for Nowhere {
  fn resend(&self, envelope: Envelope<I, G>) -> Result<(), Unsent<I, G>> {
    Err(Unsent {
      envelope,
      full: false,
    })
  }
}

/// A turn's doors, whose caught panics go to their hands when the doors are dropped, and so does
/// what their settles left to be finished: an unwind out of the body's call keeps them too.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
struct Drained<'a, 't, G: Claim, D> {
  doors: MemberDoors<'t, G, D>,
  into: &'a mut Vec<Caught>,
  after: &'a mut After<G::Origin>,
  cause: &'a mut Option<Displacement>,
}

impl<G: Claim, D> Drop for Drained<'_, '_, G, D> {
  fn drop(&mut self) {
    self.into.append(&mut self.doors.caught());
    self.after.join(self.doors.after());
    if let Some(cause) = self.doors.cause.take() {
      note(self.cause, cause);
    }
  }
}

/// Notes `why` as what a turn's stream is interrupted for: the first cause stands.
fn note(cause: &mut Option<Displacement>, why: Displacement) {
  cause.get_or_insert(why);
}

/// How a member finishes what an act of its team's table left, at a boundary of its own and at a
/// loss.
///
/// A mark is told on the member's clone, taken out for an act that names no item: the item that
/// the clone's last act named was another one, and may be of another stream. Where the cell holds
/// no clone, or is closed, the mark is owed to the team, and the flusher is woken. The claims that
/// were handed over are worked off here, until the member's heartbeat meets its fence: the flusher
/// was woken as they were handed, and has the rest.
struct OnMember<'a, G: Claim, D, O> {
  way: Downward<'a, D, G::Origin>,
  lends: &'a LateLends<G>,
  heartbeat: &'a Heartbeat,
  beat: &'a Beat,
  caught: &'a mut Vec<Caught>,
  output: PhantomData<fn() -> O>,
}

impl<G: Claim, D: Downstream<G::Origin, O>, O> Acts<G> for OnMember<'_, G, D, O> {
  fn tell(&mut self, owed: Owed<G::Origin>) {
    held_mark::<G::Origin, O, D>(self.way, owed, self.caught);
  }

  fn help(&mut self, handed: usize) {
    let (lends, record) = (self.lends, self.way.record);
    work_off(self, lends, &record.tally, handed);
  }

  fn spend(&mut self, spent: Spent) {
    spent.let_go(self.caught);
  }

  fn caught(&mut self) -> &mut Vec<Caught> {
    self.caught
  }

  /// Each lend is a sign of life, as an answer is: many of them are no silence.
  fn goes_on(&mut self) -> bool {
    self.heartbeat.progress(self.beat).is_ok()
  }
}

/// How many takes a task member makes in one poll before yielding its worker back; and how many
/// listings one take of a keyed member's may find worth nothing before it does.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
pub(crate) const TAKES_PER_POLL: usize = 32;

/// What a `Defect` says where a member's quota admitted no lane.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
const NO_LANE: &str = "a member's quota admitted no lane";

/// What a `Defect` says where a member's receiver cell read unfilled after enlistment.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
const UNFILLED_RECEIVER: &str = "a member's receiver cell was unfilled after enlistment";

/// What one step of [`Loop`] sends itself, for its runner to forward: facts that are not end facts
/// (`Built` and `Recovered`), caught panics of callers' code, and defects of the crate's own.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
#[derive(Default)]
pub(crate) struct Outbox {
  /// Facts the machine sends itself (`Built` and `Recovered`).
  pub(crate) facts: Vec<Fact>,
  /// Caught panics of callers' code, for the observer.
  pub(crate) caught: Vec<Caught>,
  /// Defects of the crate's own, for the observer.
  pub(crate) defects: Vec<Defect>,
}

/// How a generation's loop ended: what its [`ExitGuard`] is told.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum End {
  /// A stated end: the fact the guard sends as its last act (`Lost`, `Unbuilt`, `Exited`, `Late`,
  /// or `Crashed` for a fenced task).
  Stated(Fact),
  /// An end with nothing to say: the member was reclaimed at a stop, with no fence, which its
  /// claims read closed say. The supervisor counts it no more.
  Quiet,
  /// A crash: the guard sends `Crashed`.
  Crash,
}

/// What one step of [`Loop`] asks of its runner. It borrows nothing from the machine.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Ask {
  /// Another step stands ready, with no park between.
  Go,
  /// The poll ends here: a thread calls `park::park`, a task awaits `park::rest()`, and the `Sim`
  /// parks its member.
  Park,
  /// A task gives its worker back, and is polled again at once: after `Built`, after each
  /// `Recovered`, and at `TAKES_PER_POLL`. A thread hands its turn over, which is nothing but under
  /// the `Stepper`; the `Sim` reads it as `Go`.
  Yield,
  /// The body is built, under the build's own word. The runner calls the caller's build under a
  /// catch, and reports the result through [`Loop::built`].
  Build,
  /// The body is called. The runner lends the turn's items and doors through [`Loop::lend`], runs
  /// the body's call under a catch, and reports how it ended through [`Loop::called`].
  Call,
  /// The body's `finish` is called. The runner lends it through [`Loop::lend_tail`], runs it under
  /// a catch, and reports how it ended through [`Loop::finish_ended`].
  Finish,
  /// The body's state is dropped, under a catch. The runner reports completion through
  /// [`Loop::state_dropped`].
  DropState,
  /// The generation has ended. The runner tells its [`ExitGuard`] this end and returns.
  End(End),
}

/// How a runner's build ended, handed back to [`Loop::built`].
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BuildEnd {
  /// The state was built.
  Built,
  /// The build returned a recoverable or permanent refusal, with its error formatted as text.
  Unbuilt(Unbuilt<Utf8Bytes>),
  /// The build panicked, with this message.
  Panicked(Utf8Bytes),
}

/// How a body's call ended, handed back to [`Loop::called`].
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
pub(crate) enum CallEnd<F, M = Infallible> {
  /// The call returned, or panicked, with this end.
  Ended(Ended<F>),
  /// A `prepare` returned this, and the state stands: what it made of the item, or a fault.
  Made(M),
  /// On a task, a write inside a poll of the call met the fence: the body's future was let go, and
  /// the machine goes straight to letting go.
  Fenced,
}

/// How a body's `finish` ended, handed back to [`Loop::finish_ended`].
pub(crate) enum FinishEnd {
  /// It returned.
  Returned,
  /// It panicked, with this payload.
  Panicked(Held<Box<dyn Any + Send>>),
  /// On a task, a write inside a poll of it met the fence: the body's future was let go, and the
  /// machine goes straight to letting go.
  Fenced,
}

/// Shared references for [`park::in_call`](crate::park::in_call)'s between-poll cleanup of a door
/// that its body let go, copied out of [`Lending`] so the body's future can hold the doors
/// mutably while `in_call` holds this cleanup alongside it.
pub(crate) struct Cleanup<'a, D, Origin> {
  heartbeat: &'a Heartbeat,
  beat: &'a Beat,
  way: Downward<'a, D, Origin>,
  dropped: &'a AtomicBool,
  vacated: &'a AtomicBool,
  request: &'a GenRequestCell,
  request_dropped: &'a AtomicBool,
}

// By hand: seven shared references, which are `Copy` whatever `D` and `Origin` are.
impl<D, Origin> Clone for Cleanup<'_, D, Origin> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<D, Origin> Copy for Cleanup<'_, D, Origin> {}

impl<'a, D, Origin> Cleanup<'a, D, Origin> {
  #[cfg(test)]
  pub(crate) const fn new(
    heartbeat: &'a Heartbeat,
    beat: &'a Beat,
    way: Downward<'a, D, Origin>,
    dropped: &'a AtomicBool,
    vacated: &'a AtomicBool,
    request: &'a GenRequestCell,
    request_dropped: &'a AtomicBool,
  ) -> Self {
    Self {
      heartbeat,
      beat,
      way,
      dropped,
      vacated,
      request,
      request_dropped,
    }
  }

  pub(crate) const fn heartbeat(&self) -> &'a Heartbeat {
    self.heartbeat
  }

  pub(crate) const fn beat(&self) -> &'a Beat {
    self.beat
  }

  /// Cleans up after the doors that the body let go of, by [`change_parked_clone`] and
  /// [`clean_parked_request`], and forwards every caught panic to `on_caught` before it returns, so
  /// that none is kept across a pending poll.
  ///
  /// Where the body let go of no door, it writes nothing. A wait's word with the door bit is a
  /// door's own to write, in a poll of that door. So after a poll of the body the kept word says
  /// what that poll did: a wait's word with the door bit, where a door was polled and parked; and
  /// `Working` with the door bit, where a door is open and was not polled, whose wait nobody
  /// attends to. A wait that rests in a cell says neither, and is not read here.
  ///
  /// Where the body let go of a door, the cleanup ends in the word it found, where that is a wait's
  /// word of the other door, polled since; and else in `Working` with the door bit clear.
  pub(crate) fn run(&self, mut on_caught: impl FnMut(Caught)) -> Result<(), Fenced>
  where
    D: Clone,
  {
    let emit_dropped = self.dropped.load(Ordering::Relaxed);
    let request_dropped = self.request_dropped.load(Ordering::Relaxed);
    if !emit_dropped && !request_dropped {
      return Ok(());
    }
    let kept = self.beat.reading();
    let live = kept.door
      && match kept.activity {
        Activity::Emitting => !emit_dropped,
        Activity::Requesting => !request_dropped,
        Activity::Idle | Activity::Working => false,
      };
    let restore = if live {
      (kept.activity, true)
    } else {
      (Activity::Working, false)
    };
    let mut caught = Vec::new();
    let emit = change_parked_clone(
      self.way,
      self.heartbeat,
      self.beat,
      self.dropped,
      self.vacated,
      restore,
      &mut caught,
    );
    let request = if emit.is_ok() {
      clean_parked_request(
        self.request,
        self.heartbeat,
        self.beat,
        self.request_dropped,
        restore,
        &mut caught,
      )
    } else {
      Ok(())
    };
    for item in caught {
      on_caught(item);
    }
    emit.and(request)
  }
}

/// The items and doors of one turn, lent out by [`Loop::lend`], and what its intake holds for it.
/// Its drop hands back to the machine what the doors caught, what their settles left, and why they
/// gave the turn's stream up, an unwind out of the body's call too.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
pub(crate) struct Lending<'a, N: Intake, D> {
  items: &'a [N::Item],
  /// It has the state of the turn's stream, and what the turn's item was prepared to.
  intake: &'a mut N,
  /// Which of the body's calls this turn is.
  stage: Stage,
  /// Whether the turn's one item ends its stream.
  last: bool,
  doors: MemberDoors<'a, N::Claim, D>,
  caught: &'a mut Vec<Caught>,
  after: &'a mut After<<N::Claim as Claim>::Origin>,
  cause: &'a mut Option<Displacement>,
}

/// One lent call and its mutable turn doors.
type LentCall<'call, 'doors, N, D> = (
  Call<'call, <N as Intake>::Item, <N as Intake>::Stream, <N as Intake>::Made>,
  &'call mut MemberDoors<'doors, <N as Intake>::Claim, D>,
);

#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
impl<'a, N: Intake, D> Lending<'a, N, D> {
  pub(crate) const fn items(&self) -> &'a [N::Item] {
    self.items
  }

  pub(crate) fn doors(&mut self) -> &mut MemberDoors<'a, N::Claim, D> {
    &mut self.doors
  }

  /// Which of the body's calls this turn is.
  pub(crate) const fn stage(&self) -> Stage {
    self.stage
  }

  /// What the turn's item was prepared to. Its caller takes it once, for an `advance`.
  pub(crate) fn made(&mut self) -> Option<N::Made> {
    self.intake.lent()
  }

  /// Whether the turn's one item ends its stream.
  pub(crate) const fn is_last(&self) -> bool {
    self.last
  }

  /// The call that this turn makes, and its doors. None, where what its stage is given is not
  /// there: no intake opens such a turn. What a `prepare` made leaves the intake here, once.
  pub(crate) fn call(&mut self) -> Option<LentCall<'_, 'a, N, D>> {
    let given = match self.stage {
      Stage::Prepare => Given::Prepare,
      Stage::Work => Given::Work(self.intake.stream(self.caught)?),
      Stage::Advance => {
        let made = self.made()?;
        let Some(stream) = self.intake.stream(self.caught) else {
          discard(made);
          return None;
        };
        Given::Advance(stream, made)
      }
    };
    let call = Call {
      items: self.items,
      last: self.last,
      given,
    };
    Some((call, &mut self.doors))
  }

  /// Shared cleanup handle for [`park::in_call`](crate::park::in_call), copying only shared
  /// references so the borrow of `self` ends at once.
  pub(crate) const fn cleanup(&self) -> Cleanup<'a, D, <N::Claim as Claim>::Origin> {
    self.doors.cleanup()
  }

  /// What tells the body that its member is to end, copying only shared references so the borrow of
  /// `self` ends at once.
  pub(crate) const fn ends(&self) -> Ends<'a> {
    self.doors.ends()
  }
}

impl<N: Intake, D> Drop for Lending<'_, N, D> {
  fn drop(&mut self) {
    self.caught.append(&mut self.doors.caught());
    self.after.join(self.doors.after());
    if let Some(cause) = self.doors.cause.take() {
      note(self.cause, cause);
    }
  }
}

/// What a `finish` is lent by [`Loop::lend_tail`]: its stream's state, and its doors. Its drop hands
/// back to the machine what the doors caught, as a [`Lending`]'s does. A tail's doors settle nothing
/// and give nothing up: nothing else comes back.
pub(crate) struct TailLending<'a, S, G: Claim, D> {
  stream: &'a mut S,
  doors: MemberDoors<'a, G, D>,
  caught: &'a mut Vec<Caught>,
}

impl<'a, S, G: Claim, D> TailLending<'a, S, G, D> {
  /// The stream's state, and a mutable borrow of the doors, for building a [`Tail`](crate::Tail).
  pub(crate) const fn split(&mut self) -> (&mut S, &mut MemberDoors<'a, G, D>) {
    (&mut *self.stream, &mut self.doors)
  }

  /// Shared cleanup handle for [`park::in_call`](crate::park::in_call), copying only shared
  /// references so the borrow of `self` ends at once.
  pub(crate) const fn cleanup(&self) -> Cleanup<'a, D, G::Origin> {
    self.doors.cleanup()
  }

  /// What tells the body that its member is to end, copying only shared references so the borrow of
  /// `self` ends at once.
  pub(crate) const fn ends(&self) -> Ends<'a> {
    self.doors.ends()
  }
}

impl<S, G: Claim, D> Drop for TailLending<'_, S, G, D> {
  fn drop(&mut self) {
    self.caught.append(&mut self.doors.caught());
  }
}

/// Which step of [`Loop`] runs next.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
enum Phase {
  Build,
  Building,
  BuildWrite(BuildEnd),
  BuildFact(BuildEnd),
  EnlistWrite,
  EnlistPoll,
  TakeWrite,
  TakePoll,
  /// The take brought a stream with no item to work: its state is dropped, or it rests again.
  StateWrite,
  Lend,
  WorkingWrite,
  Begin,
  Before,
  CallBegin,
  Calling,
  CallEnd,
  Conclude,
  After,
  FinishBegin,
  Finishing,
  FinishEnd,
  /// The end of a turn, or of a take, in a stream; or of a `finish`. `flush`: a call came, so its
  /// flush follows.
  Boundary {
    flush: bool,
  },
  DroppingState,
  ReportWrite(Unsealed),
  ReportSend(Unsealed),
  FlushWrite,
  FlushPoll,
  EndWrite,
  EndDrop,
  EndDropping,
  EndIdle,
  ExitedFact,
  LetGo,
  LetGoDropping,
  LastFact,
  Ended,
}

/// A member's loop, as a machine of steps: shared by a member's thread, a member's task, and the
/// single-threaded team simulator.
///
/// Each call of [`step`](Self::step) makes one write of the heartbeat, or one act, and answers
/// what it asks of its runner through [`Ask`]. Every write comes before the act behind it, and a
/// write that meets the fence's mark moves to letting go. Between two parks the machine holds
/// nothing of the team's outside its cells.
#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
pub(crate) struct Loop<N: Intake, D, O> {
  member: Member,
  kind: MemberKind,
  words: Arc<Words>,
  beat: Beat,
  waker: Waker,
  intake: N,
  hands: Option<Hands<N::Item, N::Claim, D, O>>,
  /// The lanes that the downstream closed to this generation, by the index of the caller's
  /// vocabulary.
  closed: Array<bool, N::Lanes>,
  vacated: AtomicBool,
  dropped: AtomicBool,
  request_dropped: AtomicBool,
  state_built: bool,
  aborting: bool,
  lost: bool,
  crashing: bool,
  /// Whether its claims read closed as it let go: its supervisor reclaimed it.
  reclaimed: bool,
  turns: u64,
  items: u64,
  takes_this_poll: usize,
  ended: Option<Ended<<N::Claim as Claim>::Fault>>,
  stated_end: Option<Fact>,
  phase: Phase,
}

/// Drains caught panics and defects from `hands` into `out`.
fn drain_hands<I, G: Claim, D: Downstream<G::Origin, O>, O>(
  hands: &mut Hands<I, G, D, O>,
  out: &mut Outbox,
) where
  G::Fault: fmt::Display,
{
  out.caught.append(&mut hands.caught());
  out.defects.append(&mut hands.defects());
}

#[allow(
  dead_code,
  reason = "driven from member threads, tasks, and the supervisor's driver"
)]
impl<N: Intake, D: Downstream<<N::Claim as Claim>::Origin, O>, O> Loop<N, D, O>
where
  <N::Claim as Claim>::Fault: fmt::Display,
{
  /// A generation's loop, over the intake that `seed` makes, ready to ask its runner to build the
  /// body's state.
  pub(crate) fn new(
    member: Member,
    kind: MemberKind,
    words: Arc<Words>,
    waker: Waker,
    seed: N::Seed,
    hands: Hands<N::Item, N::Claim, D, O>,
  ) -> Self {
    Self {
      member,
      kind,
      words,
      beat: Beat::new(),
      waker,
      intake: N::new(seed),
      hands: Some(hands),
      closed: Array::default(),
      vacated: AtomicBool::new(false),
      dropped: AtomicBool::new(false),
      request_dropped: AtomicBool::new(false),
      state_built: false,
      aborting: false,
      lost: false,
      crashing: false,
      reclaimed: false,
      turns: 0,
      items: 0,
      takes_this_poll: 0,
      ended: None,
      stated_end: None,
      phase: Phase::Build,
    }
  }

  /// Makes one step of the loop, appending any facts (`Built`, `Recovered`), caught panics, and
  /// defects to `out`, and answers what the machine asks of its runner.
  pub(crate) fn step(&mut self, out: &mut Outbox) -> Ask {
    let phase = mem::replace(&mut self.phase, Phase::Ended);
    match phase {
      Phase::Build => {
        self.phase = Phase::Building;
        Ask::Build
      }
      Phase::Building => {
        debug_assert!(false, "runner must report `built` before stepping again");
        self.phase = Phase::Building;
        Ask::Build
      }
      Phase::BuildWrite(built) => {
        let fenced = self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Idle, None, false, false)
          .is_err();
        // A build that failed has no state to let go of, and its answer decides whether its member
        // is built again: it is stated, however late it comes.
        self.phase = if fenced && matches!(built, BuildEnd::Built) {
          Phase::LetGo
        } else {
          Phase::BuildFact(built)
        };
        Ask::Go
      }
      Phase::BuildFact(built) => match built {
        BuildEnd::Built => {
          out.facts.push(Fact::Built(self.member));
          self.takes_this_poll = 0;
          self.phase = Phase::EnlistWrite;
          Ask::Yield
        }
        BuildEnd::Unbuilt(reason) => {
          self.hands = None;
          self.phase = Phase::Ended;
          Ask::End(End::Stated(Fact::Unbuilt(self.member, Ok(reason))))
        }
        BuildEnd::Panicked(reason) => {
          self.hands = None;
          self.phase = Phase::Ended;
          Ask::End(End::Stated(Fact::Unbuilt(self.member, Err(reason))))
        }
      },
      Phase::EnlistWrite => self.write(Activity::Idle, None, false, false, Phase::EnlistPoll),
      Phase::EnlistPoll => {
        let Some(hands) = self.hands.as_ref() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        match hands.shares.downstream.look(&self.waker, &mut out.caught) {
          Ok(Looked::Filled) => {
            self.vacated.store(false, Ordering::Relaxed);
            self.phase = Phase::TakeWrite;
            Ask::Go
          }
          Ok(Looked::Closed) => {
            self.phase = Phase::LetGo;
            Ask::Go
          }
          Ok(Looked::Empty) => {
            if self.words.stop().is_raised() {
              self.aborting = true;
              self.phase = Phase::EndWrite;
              Ask::Go
            } else {
              self.takes_this_poll = 0;
              self.phase = Phase::EnlistWrite;
              Ask::Park
            }
          }
          Err(payload) => {
            if let Some(payload) = payload.into_inner() {
              out.caught.push(Caught::new(CallbackKind::Waker, payload));
            }
            self.phase = Phase::LetGo;
            Ask::Go
          }
        }
      }
      Phase::TakeWrite => {
        if self.words.stop().is_raised() {
          self.aborting = true;
          self.phase = Phase::EndWrite;
          return Ask::Go;
        }
        if self.vacated.load(Ordering::Relaxed) {
          self.phase = Phase::EnlistWrite;
          return Ask::Go;
        }
        if self.takes_this_poll >= TAKES_PER_POLL {
          self.takes_this_poll = 0;
          self.phase = Phase::TakeWrite;
          return Ask::Yield;
        }
        self.write(Activity::Idle, None, false, false, Phase::TakePoll)
      }
      Phase::TakePoll => {
        let polled = self
          .intake
          .poll_take(&mut Context::from_waker(&self.waker), &mut out.caught);
        match polled {
          Poll::Ready(Took::Work) => {
            self.takes_this_poll = self.takes_this_poll.saturating_add(1);
            self.phase = Phase::Lend;
            Ask::Go
          }
          Poll::Ready(Took::State) => {
            self.takes_this_poll = self.takes_this_poll.saturating_add(1);
            self.phase = Phase::StateWrite;
            Ask::Go
          }
          Poll::Ready(Took::Finish) => {
            self.takes_this_poll = self.takes_this_poll.saturating_add(1);
            // An aborting stop gives no hook: the state goes as a closed stream's does, and the next
            // take reads the stop. Such a stop ends the input before it signals the members, so the
            // take may have found the end while this member's own word is still to come: the team's
            // record says so by then.
            let ends_early = self.words.stop().is_raised()
              || self
                .hands
                .as_ref()
                .is_some_and(|hands| hands.shares.record.is_ended_early());
            self.phase = if ends_early {
              Phase::StateWrite
            } else {
              Phase::FinishBegin
            };
            Ask::Go
          }
          Poll::Ready(Took::Yield) => {
            self.takes_this_poll = 0;
            self.phase = Phase::TakeWrite;
            Ask::Yield
          }
          Poll::Ready(Took::Ended) => {
            self.aborting = false;
            self.phase = Phase::EndWrite;
            Ask::Go
          }
          Poll::Ready(Took::Closed) => {
            self.phase = Phase::LetGo;
            Ask::Go
          }
          Poll::Ready(Took::Unfilled) => {
            out.defects.push(Defect::new(UNFILLED_RECEIVER));
            self.crashing = true;
            self.phase = Phase::LetGo;
            Ask::Go
          }
          Poll::Ready(Took::Defect) => {
            out.defects.push(Defect::new(NO_LANE));
            self.crashing = true;
            self.phase = Phase::LetGo;
            Ask::Go
          }
          Poll::Pending => {
            if self.words.stop().is_raised() {
              self.aborting = true;
              self.phase = Phase::EndWrite;
              Ask::Go
            } else {
              self.takes_this_poll = 0;
              self.phase = Phase::TakeWrite;
              Ask::Park
            }
          }
        }
      }
      Phase::StateWrite => self.write(
        Activity::Working,
        None,
        false,
        false,
        Phase::Boundary { flush: false },
      ),
      Phase::Lend => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let intake = &mut self.intake;
        let lent = hands.lend(|into| intake.open(into));
        drain_hands(hands, out);
        self.phase = match lent {
          Lent::Turn => Phase::WorkingWrite,
          Lent::Nothing => Phase::TakeWrite,
          Lent::Closed => Phase::LetGo,
        };
        Ask::Go
      }
      Phase::WorkingWrite => {
        if self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Working, None, false, false)
          .is_err()
        {
          self.phase = Phase::LetGo;
        } else {
          self.turns = self.turns.saturating_add(1);
          self.words.store_turns(self.turns);
          if let Some(hands) = self.hands.as_ref() {
            let lent = u64::try_from(hands.places.len()).unwrap_or(u64::MAX);
            self.items = self.items.saturating_add(lent);
            self.words.store_items(self.items);
          }
          self.phase = Phase::Begin;
        }
        Ask::Go
      }
      Phase::Begin => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        hands.begin();
        drain_hands(hands, out);
        self.phase = Phase::Before;
        Ask::Go
      }
      Phase::Before => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let ran = hands.run(self.words.heartbeat(), &self.beat);
        drain_hands(hands, out);
        match ran {
          Ran::More => {
            self.phase = Phase::Before;
            Ask::Go
          }
          Ran::Call
            if N::STREAMS
              && hands.stage() != Stage::Prepare
              && self.intake.stream(&mut out.caught).is_none() =>
          {
            // The stream's state could not be made: the body is not called, and its item reads so.
            // A `prepare` has no state of its item's stream, and asks for none.
            hands.unopened();
            drain_hands(hands, out);
            self.lost = false;
            self.phase = Phase::After;
            Ask::Go
          }
          Ran::Call => {
            self.lost = false;
            self.phase = Phase::CallBegin;
            Ask::Go
          }
          Ran::Done => {
            self.phase = if N::STREAMS {
              Phase::Boundary { flush: false }
            } else {
              Phase::TakeWrite
            };
            Ask::Go
          }
          ran => self.after(ran, out),
        }
      }
      Phase::CallBegin => {
        let stage = self.stage();
        if self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          self.phase = Phase::LetGo;
          Ask::Go
        } else {
          self.phase = Phase::Calling;
          Ask::Call
        }
      }
      Phase::Calling => {
        debug_assert!(false, "runner must report `called` before stepping again");
        self.phase = Phase::Calling;
        Ask::Call
      }
      Phase::CallEnd => {
        let stage = self.stage().filter(|_| self.lost);
        self.write(Activity::Working, stage, false, false, Phase::Conclude)
      }
      Phase::Conclude => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let Some(ended) = self.ended.take() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        hands.conclude(ended);
        drain_hands(hands, out);
        self.phase = Phase::After;
        Ask::Go
      }
      Phase::After => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let ran = hands.run(self.words.heartbeat(), &self.beat);
        drain_hands(hands, out);
        self.after(ran, out)
      }
      Phase::FinishBegin => {
        if self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Working, None, true, false)
          .is_err()
        {
          self.phase = Phase::LetGo;
          Ask::Go
        } else {
          self.words.count_hook();
          self.phase = Phase::Finishing;
          Ask::Finish
        }
      }
      Phase::Finishing => {
        debug_assert!(
          false,
          "runner must report `finish_ended` before stepping again"
        );
        self.phase = Phase::Finishing;
        Ask::Finish
      }
      Phase::FinishEnd => {
        let then = if self.lost {
          Phase::After
        } else {
          Phase::Boundary { flush: true }
        };
        let ask = self.write(Activity::Working, None, false, false, then);
        // A `finish` that came back to the fence is counted by nobody.
        if matches!(self.phase, Phase::Boundary { .. })
          && let Some(hands) = self.hands.as_ref()
        {
          hands.shares.record.finished.add();
        }
        ask
      }
      Phase::Boundary { flush } => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        {
          let (cause, mut acts) = hands.finish(self.words.heartbeat(), &self.beat);
          self.intake.boundary(cause, &mut acts);
        }
        drain_hands(hands, out);
        self.phase = if flush {
          Phase::FlushWrite
        } else {
          Phase::TakeWrite
        };
        Ask::Go
      }
      Phase::DroppingState => {
        debug_assert!(
          false,
          "runner must report `state_dropped` before stepping again"
        );
        self.phase = Phase::DroppingState;
        Ask::DropState
      }
      Phase::ReportWrite(unsealed) => {
        if self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Idle, None, false, false)
          .is_err()
        {
          // The fact is never sealed: an explanation is spent only where it is told.
          self.phase = Phase::LetGo;
        } else {
          self.phase = Phase::ReportSend(unsealed);
        }
        Ask::Go
      }
      Phase::ReportSend(unsealed) => {
        self.stated_end = Some(unsealed.seal());
        self.phase = Phase::After;
        Ask::Go
      }
      Phase::FlushWrite => self.write(Activity::Emitting, None, false, false, Phase::FlushPoll),
      Phase::FlushPoll => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let polled = hands.poll_flush(&mut Context::from_waker(&self.waker));
        drain_hands(hands, out);
        match polled {
          Poll::Ready(()) => {
            self.phase = Phase::TakeWrite;
            Ask::Go
          }
          Poll::Pending => {
            if self.words.stop().is_raised() {
              self.aborting = true;
              self.phase = Phase::EndWrite;
              Ask::Go
            } else {
              self.takes_this_poll = 0;
              self.phase = Phase::FlushWrite;
              Ask::Park
            }
          }
        }
      }
      Phase::EndWrite => self.write(Activity::Working, None, false, false, Phase::EndDrop),
      Phase::EndDrop => {
        self.intake.let_go(&mut out.caught);
        self.phase = Phase::EndDropping;
        Ask::DropState
      }
      Phase::EndDropping => {
        debug_assert!(
          false,
          "runner must report `state_dropped` before stepping again"
        );
        self.phase = Phase::EndDropping;
        Ask::DropState
      }
      Phase::EndIdle => self.write(Activity::Idle, None, false, false, Phase::ExitedFact),
      Phase::ExitedFact => {
        let stopping = if self.aborting {
          Stopping::Aborting
        } else {
          Stopping::Graceful
        };
        self.hands = None;
        self.phase = Phase::Ended;
        Ask::End(End::Stated(Fact::Exited {
          member: self.member,
          stopping,
        }))
      }
      Phase::LetGo => {
        self.let_go(out);
        if self.state_built {
          self.phase = Phase::LetGoDropping;
          Ask::DropState
        } else {
          self.phase = Phase::LastFact;
          Ask::Go
        }
      }
      Phase::LetGoDropping => {
        debug_assert!(
          false,
          "runner must report `state_dropped` before stepping again"
        );
        self.phase = Phase::LetGoDropping;
        Ask::DropState
      }
      Phase::LastFact => {
        let end = if self.crashing {
          End::Crash
        } else if self.words.heartbeat().is_fenced() {
          match self.kind {
            MemberKind::Thread => End::Stated(Fact::Late(self.member)),
            MemberKind::Task => End::Stated(Fact::Crashed(self.member)),
          }
        } else if self.reclaimed {
          End::Quiet
        } else {
          // Its cells were closed under it, and its claims were not: a clone could not be made for
          // it, at a stop or not, and its supervisor still counts it.
          End::Crash
        };
        self.phase = Phase::Ended;
        Ask::End(end)
      }
      Phase::Ended => {
        self.phase = Phase::Ended;
        Ask::End(End::Quiet)
      }
    }
  }

  /// The generation's heartbeat, read before starting or repolling a build.
  pub(crate) fn heartbeat(&self) -> &Heartbeat {
    self.words.heartbeat()
  }

  /// Moves directly to letting go when a build observed the fence before completing.
  pub(crate) fn build_fenced(&mut self) {
    self.phase = Phase::LetGo;
  }

  /// Reports how the runner's build ended after [`Ask::Build`].
  pub(crate) fn built(&mut self, built: BuildEnd) {
    if matches!(built, BuildEnd::Built) {
      self.state_built = true;
    }
    self.phase = Phase::BuildWrite(built);
  }

  /// Lends a `finish` its stream's state and its doors, after [`Ask::Finish`]. It has no items.
  pub(crate) fn lend_tail(&mut self) -> Option<TailLending<'_, N::Stream, N::Claim, D>> {
    let hands = self.hands.as_mut()?;
    let finishing = self.intake.finishing();
    debug_assert!(
      finishing.is_some(),
      "a take that owes a `finish` has a state, and an item that was worked"
    );
    let (stream, filed) = finishing?;
    let state = DoorState {
      heartbeat: self.words.heartbeat(),
      beat: &self.beat,
      stop: self.words.stop(),
      closed: self.closed.as_mut_slice(),
      vacated: &self.vacated,
      dropped: &self.dropped,
      request: &hands.shares.request,
      services: &hands.shares.services,
      request_dropped: &self.request_dropped,
    };
    Some(TailLending {
      stream,
      doors: MemberDoors::new(
        &mut hands.ledger,
        &hands.shares.claims,
        hands.shares.way(self.member),
        core::slice::from_ref(filed),
        state,
      )
      .of_a_tail(),
      caught: &mut hands.caught,
    })
  }

  /// Reports how the body's `finish` ended after [`Ask::Finish`].
  pub(crate) fn finish_ended(&mut self, ended: FinishEnd) {
    self.phase = match ended {
      FinishEnd::Fenced => Phase::LetGo,
      FinishEnd::Returned => Phase::FinishEnd,
      FinishEnd::Panicked(payload) => {
        self.lost = true;
        if let Some(hands) = self.hands.as_mut() {
          hands.finish_panicked(payload);
        }
        Phase::FinishEnd
      }
    };
  }

  /// Lends the turn's items and doors for one call into the body, after [`Ask::Call`].
  pub(crate) fn lend(&mut self) -> Option<Lending<'_, N, D>> {
    let hands = self.hands.as_mut()?;
    let (stage, last) = (hands.stage(), hands.is_last());
    let state = DoorState {
      heartbeat: self.words.heartbeat(),
      beat: &self.beat,
      stop: self.words.stop(),
      closed: self.closed.as_mut_slice(),
      vacated: &self.vacated,
      dropped: &self.dropped,
      request: &hands.shares.request,
      services: &hands.shares.services,
      request_dropped: &self.request_dropped,
    };
    Some(Lending {
      items: hands.items.as_slice(),
      intake: &mut self.intake,
      stage,
      last,
      doors: MemberDoors::new(
        &mut hands.ledger,
        &hands.shares.claims,
        hands.shares.way(self.member),
        &hands.filed,
        state,
      ),
      caught: &mut hands.caught,
      after: &mut hands.after,
      cause: &mut hands.cause,
    })
  }

  /// Reports how the body's call ended after [`Ask::Call`].
  pub(crate) fn called(&mut self, ended: CallEnd<<N::Claim as Claim>::Fault, N::Made>) {
    match ended {
      CallEnd::Fenced => self.phase = Phase::LetGo,
      CallEnd::Made(made) => {
        // It rests in the intake from here on: nothing of it is in this frame.
        let whole = self.intake.keep(made);
        self.lost = false;
        self.ended = Some(Ended::Made { whole });
        self.phase = Phase::CallEnd;
      }
      CallEnd::Ended(ended) => {
        self.lost = match &ended {
          Ended::Panicked(_) => true,
          Ended::Returned(returned) => matches!(returned.get(), Some(Err(Fault::Fatal(_)))),
          Ended::Made { .. } => false,
        };
        self.ended = Some(ended);
        self.phase = Phase::CallEnd;
      }
    }
  }

  /// Reports that the runner has dropped the body's state after [`Ask::DropState`].
  pub(crate) fn state_dropped(&mut self) {
    self.state_built = false;
    self.phase = match self.phase {
      Phase::DroppingState => Phase::After,
      Phase::EndDropping => Phase::EndIdle,
      Phase::LetGoDropping => Phase::LastFact,
      _ => Phase::LastFact,
    };
  }

  /// Lets go of what the machine holds: any batch taken and not yet lent goes through the hands'
  /// lend; what the turn's settles left goes to the team; every stream's state goes; then caught
  /// panics and defects are drained into `out`, and the hands go. Also called by a runner after an
  /// unexpected panic outside its catch before dropping the body's state.
  pub(crate) fn let_go(&mut self, out: &mut Outbox) {
    if let Some(hands) = self.hands.as_mut() {
      if self.intake.holds() {
        let intake = &mut self.intake;
        let _ = hands.lend(|into| intake.open(into));
      }
      hands.leave();
      drain_hands(hands, out);
      self.reclaimed = hands.shares.claims.is_closed();
    }
    self.intake.let_go(&mut out.caught);
    self.ended = None;
    self.stated_end = None;
    self.hands = None;
  }

  /// The stage of the turn in hand, as its heartbeat names it.
  fn stage(&self) -> Option<Stage> {
    self.hands.as_ref().map(Hands::stage)
  }

  /// Writes the heartbeat before moving to `then`; a write that meets the fence moves to letting
  /// go.
  fn write(
    &mut self,
    activity: Activity,
    stage: Option<Stage>,
    call: bool,
    door: bool,
    then: Phase,
  ) -> Ask {
    if self
      .words
      .heartbeat()
      .set(&self.beat, activity, stage, call, door)
      .is_err()
    {
      self.phase = Phase::LetGo;
    } else {
      self.phase = then;
    }
    Ask::Go
  }

  /// Handles what `hands.run` answered after a call, or where no call came.
  fn after(&mut self, ran: Ran, out: &mut Outbox) -> Ask {
    match ran {
      Ran::More => {
        self.phase = Phase::After;
        Ask::Go
      }
      Ran::Call => {
        debug_assert!(false, "no second call comes in one turn");
        self.phase = Phase::LetGo;
        Ask::Go
      }
      Ran::DropState => {
        if N::STREAMS
          && let Some(hands) = self.hands.as_mut()
        {
          // The stream in hand is not interrupted: the reclaim, which a loss ends in, tells the
          // table whose state was lost.
          let _ = hands.finish(self.words.heartbeat(), &self.beat);
          drain_hands(hands, out);
        }
        self.intake.let_go(&mut out.caught);
        self.phase = Phase::DroppingState;
        Ask::DropState
      }
      Ran::Rest { prepared } => {
        // Out of the claims, and into the window: nothing stands between the two, no phase, no
        // await and no code of a caller's.
        if let Some(hands) = self.hands.as_mut() {
          if let Some(kept) = hands.requeue() {
            let mut acts = hands.acts(self.words.heartbeat(), &self.beat);
            self.intake.rest(kept, prepared, &mut acts);
          }
          drain_hands(hands, out);
        }
        self.phase = Phase::After;
        Ask::Go
      }
      Ran::Report(unsealed) => {
        if self.lost {
          self.phase = Phase::ReportWrite(unsealed);
          Ask::Go
        } else {
          out.facts.push(unsealed.seal());
          self.takes_this_poll = 0;
          self.phase = Phase::After;
          Ask::Yield
        }
      }
      Ran::Exit => {
        self.hands = None;
        self.phase = Phase::Ended;
        match self.stated_end.take() {
          Some(fact) => Ask::End(End::Stated(fact)),
          None => Ask::End(End::Crash),
        }
      }
      Ran::Done => {
        if let Some(hands) = self.hands.as_mut()
          && let Some(filed) = hands.worked.take()
        {
          self.intake.worked(filed, &mut out.caught);
        }
        self.phase = if N::STREAMS {
          Phase::Boundary { flush: true }
        } else {
          Phase::FlushWrite
        };
        Ask::Go
      }
      Ran::Fenced => {
        self.phase = Phase::LetGo;
        Ask::Go
      }
    }
  }

  pub(crate) const fn turns(&self) -> u64 {
    self.turns
  }

  pub(crate) const fn beat(&self) -> &Beat {
    &self.beat
  }

  /// Whether the next step calls into code that is not the crate's own.
  #[cfg(test)]
  pub(crate) const fn at_a_stop(&self) -> bool {
    matches!(
      self.phase,
      Phase::Build
        | Phase::Building
        | Phase::Begin
        | Phase::Before
        | Phase::Calling
        | Phase::Finishing
        | Phase::After
        | Phase::Boundary { .. }
        | Phase::DroppingState
        | Phase::FlushPoll
        | Phase::EndDrop
        | Phase::EndDropping
        | Phase::LetGo
        | Phase::LetGoDropping
    )
  }

  /// Whether the next step is lending what a take brought.
  #[cfg(test)]
  pub(crate) const fn is_at_lend(&self) -> bool {
    matches!(self.phase, Phase::Lend)
  }

  /// Whether the next step is running the hands before the call.
  #[cfg(test)]
  pub(crate) const fn is_at_before(&self) -> bool {
    matches!(self.phase, Phase::Before)
  }

  /// Whether the next step is running the hands after the call.
  #[cfg(test)]
  pub(crate) const fn is_at_after(&self) -> bool {
    matches!(self.phase, Phase::After)
  }

  /// Whether the next step is writing `Idle` before reporting a loss.
  #[cfg(test)]
  pub(crate) const fn is_at_report_write(&self) -> bool {
    matches!(self.phase, Phase::ReportWrite(_))
  }

  /// Whether the next step is sealing and reporting a loss, after its `Idle` write.
  #[cfg(test)]
  pub(crate) const fn is_at_report_send(&self) -> bool {
    matches!(self.phase, Phase::ReportSend(_))
  }

  /// Whether the machine is parked in its wait for work (resume phase is `TakeWrite`).
  #[cfg(test)]
  pub(crate) const fn is_waiting_for_work(&self) -> bool {
    matches!(self.phase, Phase::TakeWrite)
  }

  /// Whether the machine just asked `DropState` while letting go.
  #[cfg(test)]
  pub(crate) const fn is_letting_go(&self) -> bool {
    matches!(self.phase, Phase::LetGoDropping)
  }

  /// Drains caught panics and defects from the hands into `out` after a test's step inside a call.
  #[cfg(test)]
  pub(crate) fn drain_caught(&mut self, out: &mut Outbox) {
    if let Some(hands) = self.hands.as_mut() {
      drain_hands(hands, out);
    }
  }

  /// The member's intake.
  #[cfg(test)]
  pub(crate) const fn intake(&self) -> &N {
    &self.intake
  }

  /// Whether the next step of this loop is `Phase::Boundary`.
  #[cfg(test)]
  pub(crate) const fn is_at_boundary(&self) -> bool {
    matches!(self.phase, Phase::Boundary { .. })
  }

  /// The first item currently lent to the hands, if any.
  #[cfg(test)]
  pub(crate) fn first_item(&self) -> Option<&N::Item> {
    self.hands.as_ref().and_then(|hands| hands.items.first())
  }

  /// How many late-lend claims currently wait in `Hands::after` for this member's boundary.
  #[cfg(test)]
  pub(crate) fn after_handed(&self) -> usize {
    self.hands.as_ref().map_or(0, |hands| hands.after.handed)
  }

  /// Lets go when a test cancels a task while parked, answering the end its untold guard sends.
  #[cfg(test)]
  pub(crate) fn cancel_task(&mut self, out: &mut Outbox) -> End {
    self.let_go(out);
    self.state_built = false;
    self.phase = Phase::Ended;
    if self.words.heartbeat().is_fenced() {
      End::Stated(Fact::Crashed(self.member))
    } else {
      End::Quiet
    }
  }
}

#[cfg(all(test, not(loom)))]
mod tests;

/// What a build failure's text reads where the error's own `Display` panicked.
const BUILD_ERROR_UNWRITTEN: &str = "a build's error panicked while being written";

/// Builds the OS thread name `<label>/<index>` for a member, rejecting a label that contains a
/// NUL byte before `std::thread::Builder::spawn` could panic on it.
pub(crate) fn thread_name(label: &str, index: MemberIndex) -> Result<String, std::io::Error> {
  if label.as_bytes().contains(&0) {
    return Err(std::io::Error::new(
      std::io::ErrorKind::InvalidInput,
      "a team's label must not contain a NUL byte",
    ));
  }
  Ok(format!("{label}/{index}"))
}

/// One member's typed first-build failure slot, shared between the launch and generation 0.
pub(crate) struct LaunchSlot<E> {
  inner: Mutex<LaunchSlotState<E>>,
}

struct LaunchSlotState<E> {
  closed: bool,
  failure: Held<BuildFailure<E>>,
}

impl<E> LaunchSlot<E> {
  /// An open slot holding no failure yet.
  pub(crate) fn new() -> Arc<Self> {
    Arc::new(Self {
      inner: Mutex::new(LaunchSlotState {
        closed: false,
        failure: Held::empty(),
      }),
    })
  }

  /// Stores `failure` if the launch has not closed this slot; otherwise hands `failure` back so
  /// the caller drops it outside the lock under a catch.
  pub(crate) fn put(&self, failure: BuildFailure<E>) -> Option<BuildFailure<E>> {
    let mut state = lock(&self.inner);
    if state.closed {
      Some(failure)
    } else {
      state.failure.replace(failure)
    }
  }

  /// Closes the slot and takes whatever failure was stored there, if any.
  pub(crate) fn close_and_take(&self) -> Option<BuildFailure<E>> {
    let mut state = lock(&self.inner);
    state.closed = true;
    state.failure.take()
  }
}

/// Everything the supervisor's driver hands a member's OS thread at spawn.
///
/// The thread constructs its [`Intake`], [`Hands`] and [`Loop`] itself from these shares so
/// `pooled::threads` requires no `Send` or `Sync` bound on the body's `Fault`, and no `Send` bound
/// on `B::State`.
pub(crate) struct ThreadArgs<B: Build, N: Intake, D> {
  pub(crate) member: Member,
  pub(crate) label: Utf8Bytes,
  pub(crate) words: Arc<Words>,
  pub(crate) member_waker: std::sync::Arc<MemberWaker>,
  pub(crate) seed: N::Seed,
  pub(crate) shares: Shares<N::Item, N::Claim, D>,
  pub(crate) facts: UnboundedSender<Fact>,
  pub(crate) end_facts: UnboundedSender<Fact>,
  pub(crate) observer: std::sync::Arc<dyn Observer>,
  pub(crate) build: std::sync::Arc<B>,
  pub(crate) launch_error: Option<Arc<LaunchSlot<B::Error>>>,
}

/// Notifies the stepper seam that this generation's thread has exited, after [`ExitGuard`] has
/// queued its end fact.
struct EndStepper(std::sync::Arc<MemberWaker>);

impl Drop for EndStepper {
  fn drop(&mut self) {
    self.0.ended();
  }
}

/// Wraps [`MemberDoors`] to forward and dispose caught panic payloads immediately after each door
/// call so long-running or repeatedly yielding calls never retain unbounded panic payloads.
struct ObservedDoors<'a, 't, G: Claim, D> {
  doors: &'a mut MemberDoors<'t, G, D>,
  observer: &'a Held<std::sync::Arc<dyn Observer>>,
}

impl<'a, 't, G: Claim, D> ObservedDoors<'a, 't, G, D> {
  fn new(
    doors: &'a mut MemberDoors<'t, G, D>,
    observer: &'a Held<std::sync::Arc<dyn Observer>>,
  ) -> Self {
    Self { doors, observer }
  }

  fn flush_caught(&mut self) {
    if !self.doors.caught.get_mut().is_empty() {
      for caught in self.doors.caught() {
        tell_caught(self.observer, caught);
      }
    }
  }

  fn flush_caught_shared(&self) {
    let caught = {
      let mut slot = self.doors.caught.borrow_mut();
      if slot.is_empty() {
        Vec::new()
      } else {
        mem::take(&mut *slot)
      }
    };
    for item in caught {
      tell_caught(self.observer, item);
    }
  }
}

impl<G: Claim, D: Downstream<G::Origin, O>, O> Doors<O, G::Answer> for ObservedDoors<'_, '_, G, D> {
  fn is_answered(&self, at: usize) -> bool {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::is_answered(self.doors, at)
  }

  fn is_given_up(&self, at: usize) -> bool {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::is_given_up(self.doors, at)
  }

  fn is_withdrawn(&self, at: usize) -> bool {
    let result =
      catch_once(|| <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::is_withdrawn(self.doors, at));
    self.flush_caught_shared();
    match result {
      Ok(answer) => answer,
      Err(panic) => resume_unwind(panic),
    }
  }

  fn is_stopping(&self) -> bool {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::is_stopping(self.doors)
  }

  fn door_dropped(&self) {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::door_dropped(self.doors);
    self.flush_caught_shared();
  }

  fn request_dropped(&self) {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::request_dropped(self.doors);
    self.flush_caught_shared();
  }

  fn give_up_stream(&mut self) {
    <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::give_up_stream(self.doors);
  }

  fn answer(&mut self, at: usize, answer: G::Answer) -> Result<(), AlreadySettled<G::Answer>> {
    let result =
      catch_once(|| <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::answer(self.doors, at, answer));
    self.flush_caught();
    match result {
      Ok(reply) => reply,
      Err(panic) => resume_unwind(panic),
    }
  }

  fn emit_step(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>> {
    let result = catch_once(|| {
      <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::emit_step(self.doors, cx, emit)
    });
    self.flush_caught();
    match result {
      Ok(step) => step,
      Err(panic) => resume_unwind(panic),
    }
  }

  fn request_step(&mut self, cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()> {
    let result = catch_once(|| {
      <MemberDoors<'_, G, D> as Doors<O, G::Answer>>::request_step(self.doors, cx, request)
    });
    self.flush_caught();
    match result {
      Ok(step) => step,
      Err(panic) => resume_unwind(panic),
    }
  }
}

impl<G: Claim, D: Downstream<G::Origin, O>, O> TailDoors<O> for ObservedDoors<'_, '_, G, D> {
  fn is_stopping(&self) -> bool {
    <Self as Doors<O, G::Answer>>::is_stopping(self)
  }

  fn door_dropped(&self) {
    <Self as Doors<O, G::Answer>>::door_dropped(self);
  }

  fn emit_step(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>> {
    <Self as Doors<O, G::Answer>>::emit_step(self, cx, emit)
  }
}

/// Tells `observer` about one caught panic of a caller's callback.
pub(crate) fn tell_caught(observer: &Held<std::sync::Arc<dyn Observer>>, caught: Caught) {
  let call = caught.call;
  let panicked = CallbackPanic::caught(call, caught.into_payload());
  if let Some(observer) = observer.get() {
    tell(&**observer, &Event::CallbackPanicked(panicked));
  }
}

/// Lets `value` go under a catch, telling `observer` as [`CallbackKind::Drop`] if its destructor
/// panics.
fn let_go_telling<T>(value: T, observer: &Held<std::sync::Arc<dyn Observer>>) {
  let mut caught = Vec::new();
  let_go(value, CallbackKind::Drop, &mut caught);
  for item in caught {
    tell_caught(observer, item);
  }
}

/// Drains `outbox`: sends non-end facts through `facts` under a catch FIRST, since each wakes the
/// supervisor; then tells caught panics, each of whose payloads is dropped here, and defects to
/// `observer`.
fn flush_outbox(
  outbox: &mut Outbox,
  facts: &Held<UnboundedSender<Fact>>,
  observer: &Held<std::sync::Arc<dyn Observer>>,
) {
  for fact in outbox.facts.drain(..) {
    if let Some(sender) = facts.get() {
      // The closure sends the crate's own fact alone; only the runtime's wake may unwind.
      if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
        let _ = sender.unbounded_send(fact);
      })) {
        outbox
          .caught
          .push(Caught::new(CallbackKind::Waker, payload));
      }
    }
  }
  for caught in outbox.caught.drain(..) {
    tell_caught(observer, caught);
  }
  for defect in outbox.defects.drain(..) {
    if let Some(observer) = observer.get() {
      tell(&**observer, &Event::Defect(defect));
    }
  }
}

/// Applies the result of one build attempt, storing `body` in `state` or any launch failure in
/// `launch_error`, formatting errors under a catch, and returning the [`BuildEnd`] to feed to
/// [`Loop::built`].
fn finish_build_outcome<S, E: fmt::Display>(
  outcome: Result<Result<S, Unbuilt<E>>, Box<dyn Any + Send>>,
  state: &mut Held<S>,
  launch_error: &mut Option<Arc<LaunchSlot<E>>>,
  observer: &Held<std::sync::Arc<dyn Observer>>,
) -> BuildEnd {
  match outcome {
    Ok(Ok(body)) => {
      *launch_error = None;
      if let Some(previous) = state.replace(body) {
        let_go_telling(previous, observer);
      }
      BuildEnd::Built
    }
    Ok(Err(unbuilt)) => {
      let (is_never, error) = match unbuilt {
        Unbuilt::Later(error) => (false, error),
        Unbuilt::Never(error) => (true, error),
      };
      // The closure formats the build error alone and mutates nothing of the crate's.
      let text = match catch_unwind(AssertUnwindSafe(|| error.to_string())) {
        Ok(text) => Utf8Bytes::from(text),
        Err(payload) => {
          tell_caught(observer, Caught::new(CallbackKind::Display, payload));
          Utf8Bytes::from_static(BUILD_ERROR_UNWRITTEN)
        }
      };
      if let Some(slot) = launch_error.take() {
        if let Some(returned) = slot.put(BuildFailure::Refused(error)) {
          let_go_telling(returned, observer);
        }
      } else {
        let_go_telling(error, observer);
      }
      let end = if is_never {
        Unbuilt::Never(text)
      } else {
        Unbuilt::Later(text)
      };
      BuildEnd::Unbuilt(end)
    }
    Err(payload) => {
      let text = message(&*payload);
      if let Some(slot) = launch_error.take()
        && let Some(returned) = slot.put(BuildFailure::Panicked(text.clone()))
      {
        let_go_telling(returned, observer);
      }
      let_go_telling(payload, observer);
      BuildEnd::Panicked(text)
    }
  }
}

#[cfg(all(debug_assertions, not(loom)))]
std::thread_local! {
  static ON_MEMBER_THREAD: core::cell::Cell<bool> = const { core::cell::Cell::new(false) };
}

/// Marks the current thread as a resident member thread for the lifetime of this guard in debug
/// builds.
#[cfg(all(debug_assertions, not(loom)))]
struct MemberThreadGuard(bool);

#[cfg(all(debug_assertions, not(loom)))]
impl MemberThreadGuard {
  fn enter() -> Self {
    let previous = ON_MEMBER_THREAD
      .try_with(|flag| flag.replace(true))
      .unwrap_or(false);
    Self(previous)
  }
}

#[cfg(all(debug_assertions, not(loom)))]
impl Drop for MemberThreadGuard {
  fn drop(&mut self) {
    let _ = ON_MEMBER_THREAD.try_with(|flag| flag.set(self.0));
  }
}

/// Whether the calling thread is currently running a resident member loop (debug builds only).
#[cfg(all(debug_assertions, not(loom)))]
pub(crate) fn on_member_thread() -> bool {
  ON_MEMBER_THREAD
    .try_with(core::cell::Cell::get)
    .unwrap_or(false)
}

/// Runs one generation of a thread member to completion.
///
/// The frame order ensures that `_ended` drops last (after `exit_guard` queues the end fact), and
/// `exit_guard` drops after `state`, `machine`, `build`, `facts`, and `observer`. The outer catch
/// owns none of those values, so an unexpected panic leaves them intact for ordered teardown
/// outside the unwind.
pub(crate) fn member_loop<B, C, N, D>(args: ThreadArgs<B, N, D>)
where
  B: Build,
  C: OnThread<Body = B::State, Item = N::Item, Stream = N::Stream, Made = N::Made>,
  C::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
  N: Intake,
  N::Claim: Claim<Answer = C::Answer, Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  let ThreadArgs {
    member,
    label,
    words,
    member_waker,
    seed,
    shares,
    facts,
    end_facts,
    observer,
    build,
    launch_error,
  } = args;

  #[cfg(all(debug_assertions, not(loom)))]
  let _on_member_thread = MemberThreadGuard::enter();
  let _ended = EndStepper(std::sync::Arc::clone(&member_waker));
  let mut exit_guard = ExitGuard::new(end_facts, member, MemberKind::Thread, Arc::clone(&words));
  let observer = Held::new(observer);
  let facts = Held::new(facts);
  let build = Held::new(build);
  let mut launch_error = launch_error;
  let waker = Waker::from(std::sync::Arc::clone(&member_waker));
  let mut state: Held<B::State> = Held::empty();
  let mut outbox = Outbox::default();
  let mut machine = Loop::<N, D, C::Output>::new(
    member,
    MemberKind::Thread,
    words,
    waker.clone(),
    seed,
    Hands::new(member, label, shares),
  );

  // The closure borrows the frame's values and owns none of them: if a panic reaches this catch,
  // the machine, its hands, its batch, and the body's state remain whole for cleanup below.
  let ran = catch_unwind(AssertUnwindSafe(|| {
    park(&member_waker);
    loop {
      let ask = machine.step(&mut outbox);
      flush_outbox(&mut outbox, &facts, &observer);
      match ask {
        Ask::Go => {}
        Ask::Yield => member_waker.hand_over(),
        Ask::Park => park(&member_waker),
        Ask::Build => {
          if machine.heartbeat().is_fenced() {
            machine.build_fenced();
            continue;
          }
          let built = match build.get() {
            Some(factory) => {
              // The closure calls the caller's build factory alone; no crate state is mutated.
              let outcome = catch_unwind(AssertUnwindSafe(|| factory.build(member)));
              finish_build_outcome(outcome, &mut state, &mut launch_error, &observer)
            }
            None => BuildEnd::Panicked(Utf8Bytes::from_static("build factory missing")),
          };
          machine.built(built);
        }
        Ask::Call => {
          let Some(body) = state.get_mut() else {
            machine.called(CallEnd::Ended(Ended::returned(Ok(()))));
            continue;
          };
          let ended = {
            let Some(mut lending) = machine.lend() else {
              continue;
            };
            // `lending`'s drop returns what its doors caught.
            match lending.call() {
              Some((call, doors)) => {
                let mut observed = ObservedDoors::new(doors, &observer);
                C::call(body, call, &mut observed, &member_waker, &waker)
              }
              None => CallEnd::Ended(Ended::returned(Ok(()))),
            }
          };
          machine.called(ended);
        }
        Ask::Finish => {
          let ended = match (state.get_mut(), machine.lend_tail()) {
            (Some(body), Some(mut lending)) => {
              // `lending`'s drop returns what its doors caught.
              let (stream, doors) = lending.split();
              let mut observed = ObservedDoors::new(doors, &observer);
              C::finish(body, stream, &mut observed, &member_waker, &waker)
            }
            (None, _) => FinishEnd::Returned,
            (Some(_), None) => FinishEnd::Fenced,
          };
          machine.finish_ended(ended);
        }
        Ask::DropState => {
          if let Some(body) = state.take() {
            let_go_telling(body, &observer);
          }
          machine.state_dropped();
        }
        Ask::End(end) => {
          exit_guard.tell(end);
          break;
        }
      }
    }
  }));

  if let Err(payload) = ran {
    machine.let_go(&mut outbox);
    flush_outbox(&mut outbox, &facts, &observer);
    if let Some(body) = state.take() {
      let_go_telling(body, &observer);
    }
    dispose(payload);
    exit_guard.crashed();
  }
}

/// Everything the supervisor's driver hands a member's task at spawn.
///
/// The driver constructs [`ExitGuard`] before spawning and moves it in here so a future dropped
/// unpolled by its runtime still drops its guard after letting go of everything the task owns.
pub(crate) struct TaskArgs<B: AsyncBuild, N: Intake, D> {
  pub(crate) member: Member,
  pub(crate) label: Utf8Bytes,
  pub(crate) words: Arc<Words>,
  pub(crate) member_waker: std::sync::Arc<MemberWaker>,
  pub(crate) seed: N::Seed,
  pub(crate) shares: Shares<N::Item, N::Claim, D>,
  pub(crate) facts: UnboundedSender<Fact>,
  pub(crate) exit_guard: ExitGuard,
  pub(crate) observer: std::sync::Arc<dyn Observer>,
  pub(crate) build: std::sync::Arc<B>,
  pub(crate) launch_error: Option<Arc<LaunchSlot<B::Error>>>,
}

/// Owned state held inside a task member's attended loop.
///
/// Its `Drop` guarantees ordered cleanup on every exit path (normal completion, external abort,
/// unpolled drop, or unexpected panic caught by [`attended`]): the machine lets go of any unlent
/// batch and its hands, caught panics and defects flush to the observer, any built body state is
/// let go under a catch, and `build`, `facts`, and `observer` drop through [`Held`] without
/// unwinding.
struct TaskState<B, C, N, D>
where
  B: AsyncBuild,
  C: OnTask<Body = B::State>,
  C::Fault: fmt::Display,
  N: Intake,
  N::Claim: Claim<Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  member: Member,
  machine: Loop<N, D, C::Output>,
  outbox: Outbox,
  body: Held<B::State>,
  launch_error: Option<Arc<LaunchSlot<B::Error>>>,
  build: Held<std::sync::Arc<B>>,
  facts: Held<UnboundedSender<Fact>>,
  observer: Held<std::sync::Arc<dyn Observer>>,
  _call: PhantomData<fn() -> C>,
}

impl<B, C, N, D> Drop for TaskState<B, C, N, D>
where
  B: AsyncBuild,
  C: OnTask<Body = B::State>,
  C::Fault: fmt::Display,
  N: Intake,
  N::Claim: Claim<Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  fn drop(&mut self) {
    self.machine.let_go(&mut self.outbox);
    flush_outbox(&mut self.outbox, &self.facts, &self.observer);
    if let Some(body) = self.body.take() {
      let_go_telling(body, &self.observer);
    }
    if let Some(slot) = self.launch_error.take() {
      discard(slot);
    }
  }
}

/// Outcome of running [`AsyncBuild::build`] inside [`run_build`].
enum BuildPolled<S, E> {
  Ready(Held<Result<S, Unbuilt<E>>>),
  Panicked(Held<Box<dyn Any + Send>>),
  Fenced,
}

/// Drops a pinned build future under its catch and tells `observer` any destructor panic.
fn release_build_future<F>(
  future: &mut Pinned<'_, F>,
  observer: &Held<std::sync::Arc<dyn Observer>>,
) {
  let mut payloads = Vec::new();
  future.let_go_into(&mut payloads);
  for dropped in payloads {
    if let Some(dropped) = dropped.into_inner() {
      tell_caught(observer, Caught::new(CallbackKind::Drop, dropped));
    }
  }
}

/// Calls and awaits `factory.build(member)` under catches for construction, polling, and future
/// teardown, checking `heartbeat` before construction and before each poll so a fenced generation
/// never starts or repolls its build.
async fn run_build<B: AsyncBuild>(
  factory: &B,
  member: Member,
  heartbeat: &Heartbeat,
  observer: &Held<std::sync::Arc<dyn Observer>>,
) -> BuildPolled<B::State, B::Error> {
  if heartbeat.is_fenced() {
    return BuildPolled::Fenced;
  }
  // The closure calls the caller's build factory alone; no crate state is mutated.
  let future = match catch_unwind(AssertUnwindSafe(|| factory.build(member))) {
    Ok(future) => Held::new(future),
    Err(payload) => return BuildPolled::Panicked(Held::new(payload)),
  };
  let future = pin!(future.into_inner());
  let mut future = Pinned::new(future);
  poll_fn(|cx| {
    if heartbeat.is_fenced() {
      release_build_future(&mut future, observer);
      return Poll::Ready(BuildPolled::Fenced);
    }
    // The closure polls the pinned build future alone: one that unwinds is let go below.
    let polled = catch_unwind(AssertUnwindSafe(|| match future.future() {
      Some(fut) => fut.poll(cx),
      None => Poll::Pending,
    }));
    match polled {
      Ok(Poll::Ready(result)) => {
        // Hold the returned value outside the future's drop so a drop panic never runs beside it.
        let result = Held::new(result);
        release_build_future(&mut future, observer);
        Poll::Ready(BuildPolled::Ready(result))
      }
      Ok(Poll::Pending) => Poll::Pending,
      Err(payload) => {
        let payload = Held::new(payload);
        release_build_future(&mut future, observer);
        Poll::Ready(BuildPolled::Panicked(payload))
      }
    }
  })
  .await
}

/// Runs a single-shot closure under [`catch_unwind`], constraining closure-kind inference to
/// `FnOnce` before wrapping in [`AssertUnwindSafe`].
pub(crate) fn catch_once<R>(f: impl FnOnce() -> R) -> Result<R, Box<dyn Any + Send>> {
  catch_unwind(AssertUnwindSafe(f))
}

/// Steps one task member's loop inside [`attended`], returning how its generation ended.
async fn drive_task<R, B, C, N, D>(mut state: TaskState<B, C, N, D>) -> End
where
  R: RuntimeLite,
  B: AsyncBuild,
  C: OnTask<Body = B::State, Item = N::Item, Stream = N::Stream, Made = N::Made>,
  C::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
  N: Intake + Send,
  N::Item: Sync,
  N::Stream: Send,
  N::Claim: Claim<Answer = C::Answer, Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  loop {
    let ask = state.machine.step(&mut state.outbox);
    flush_outbox(&mut state.outbox, &state.facts, &state.observer);
    match ask {
      Ask::Go => {}
      Ask::Park => rest().await,
      Ask::Yield => R::yield_now().await,
      Ask::Build => {
        let built = match state.build.get().map(std::sync::Arc::as_ref) {
          Some(factory) => {
            match run_build(
              factory,
              state.member,
              state.machine.heartbeat(),
              &state.observer,
            )
            .await
            {
              BuildPolled::Fenced => {
                state.machine.build_fenced();
                continue;
              }
              BuildPolled::Ready(result) => match result.into_inner() {
                Some(result) => finish_build_outcome(
                  Ok(result),
                  &mut state.body,
                  &mut state.launch_error,
                  &state.observer,
                ),
                None => BuildEnd::Panicked(Utf8Bytes::from_static("build result missing")),
              },
              BuildPolled::Panicked(payload) => match payload.into_inner() {
                Some(payload) => finish_build_outcome(
                  Err(payload),
                  &mut state.body,
                  &mut state.launch_error,
                  &state.observer,
                ),
                None => BuildEnd::Panicked(Utf8Bytes::from_static("build panicked")),
              },
            }
          }
          None => BuildEnd::Panicked(Utf8Bytes::from_static("build factory missing")),
        };
        state.machine.built(built);
      }
      Ask::Call => {
        let Some(body) = state.body.get_mut() else {
          state
            .machine
            .called(CallEnd::Ended(Ended::returned(Ok(()))));
          continue;
        };
        let ended = {
          let Some(mut lending) = state.machine.lend() else {
            state.machine.called(CallEnd::Fenced);
            continue;
          };
          let around = Around {
            cleanup: lending.cleanup(),
            ends: lending.ends(),
            observer: &state.observer,
          };
          // `lending`'s drop returns what its doors caught.
          match lending.call() {
            Some((call, doors)) => {
              let mut observed = ObservedDoors::new(doors, &state.observer);
              C::call(body, call, &mut observed, around).await
            }
            None => CallEnd::Ended(Ended::returned(Ok(()))),
          }
        };
        // Nothing is awaited between a call's end and this.
        state.machine.called(ended);
      }
      Ask::Finish => {
        let ended = match (state.body.get_mut(), state.machine.lend_tail()) {
          (Some(body), Some(mut lending)) => {
            let around = Around {
              cleanup: lending.cleanup(),
              ends: lending.ends(),
              observer: &state.observer,
            };
            // `lending`'s drop returns what its doors caught.
            let (stream, doors) = lending.split();
            let mut observed = ObservedDoors::new(doors, &state.observer);
            C::finish(body, stream, &mut observed, around).await
          }
          (None, _) => FinishEnd::Returned,
          (Some(_), None) => FinishEnd::Fenced,
        };
        // Nothing is awaited between a call's end and this.
        state.machine.finish_ended(ended);
      }
      Ask::DropState => {
        if let Some(body) = state.body.take() {
          let_go_telling(body, &state.observer);
        }
        state.machine.state_dropped();
      }
      Ask::End(end) => return end,
    }
  }
}

/// Holds the attended member task ahead of its [`ExitGuard`] so struct field drop order always
/// lets go of the machine, hands, body state, build factory, facts sender, and observer before
/// [`ExitGuard`] sends the end fact — whether dropped unpolled, cancelled mid-poll, or finished.
struct TaskRunner<F> {
  task: Option<F>,
  exit_guard: ExitGuard,
}

/// Runs one generation of a task member to completion, inside [`attended`].
pub(crate) fn task_loop<R, B, C, N, D>(args: TaskArgs<B, N, D>) -> impl Future<Output = ()> + Send
where
  R: RuntimeLite,
  B: AsyncBuild,
  C: OnTask<Body = B::State, Item = N::Item, Stream = N::Stream, Made = N::Made>,
  C::Fault: fmt::Display,
  B::Error: fmt::Display + Send + 'static,
  N: Intake + Send,
  N::Item: Sync,
  N::Stream: Send,
  N::Claim: Claim<Answer = C::Answer, Fault = C::Fault>,
  D: Downstream<<N::Claim as Claim>::Origin, C::Output>,
{
  let TaskArgs {
    member,
    label,
    words,
    member_waker,
    seed,
    shares,
    facts,
    exit_guard,
    observer,
    build,
    launch_error,
  } = args;

  let waker = Waker::from(std::sync::Arc::clone(&member_waker));
  let state = TaskState {
    member,
    machine: Loop::new(
      member,
      MemberKind::Task,
      words,
      waker,
      seed,
      Hands::new(member, label, shares),
    ),
    outbox: Outbox::default(),
    body: Held::empty(),
    launch_error,
    build: Held::new(build),
    facts: Held::new(facts),
    observer: Held::new(observer),
    _call: PhantomData,
  };
  let task = attended(member_waker, drive_task::<R, B, C, N, D>(state));
  let runner = TaskRunner {
    task: Some(task),
    exit_guard,
  };
  async move {
    let mut runner = runner;
    let outcome = {
      let task = runner
        .task
        .take()
        .expect("task runner polls its attended future once");
      task.await
    };
    match outcome {
      Ok(end) => runner.exit_guard.tell(end),
      Err(payload) => {
        drop(payload);
        runner.exit_guard.crashed();
      }
    }
  }
}
