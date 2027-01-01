//! A member's way below: marks, flushes, parked downstream clones, and parked request reserves.

use core::{
  any::Any,
  mem,
  panic::AssertUnwindSafe,
  task::{Context, Poll, Waker},
};
use std::panic::catch_unwind;

#[cfg(all(test, not(loom)))]
use super::tests;
#[cfg(test)]
use crate::Fate;
use crate::{
  Activity, CallbackKind, Claim, Downstream, EmitError, Member, Outcome, Parent, Unanswered, acts,
  after::{After, Ending, Position},
  catch::{Caught, discard, dispose, let_go},
  cell::{Back, DownstreamCell, LateMarks, Moved, Owed, Taken, clone_waker, keep},
  claim::{Claims, Guarded, Owing, Settlement},
  heartbeat::{Beat, Fenced, Heartbeat},
  ledger::{Input, Ledger},
  record::Record,
  requests::{GenRequestCell, ParkedRequest, ReleaseReserve, RequestDrive, ServiceCell},
  stop::StopSignal,
  sync::{AtomicBool, Ordering},
  work::{Emit, EmitStep},
};

/// One of the three marks a downstream is told of an item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mark {
  /// The item is in a member's hands now.
  Begun,
  /// The item left those hands unsettled, and waits to be taken again.
  Requeued,
  /// The item emits nothing more, and this is what became of it.
  #[cfg(test)]
  Settled(Fate),
}

/// What an item lent to a turn is filed under: the member's own copy of its claim's origin, made
/// at the send; where it was first received; and the member that works it.
pub(crate) struct Filed<Origin> {
  pub(super) origin: Origin,
  pub(super) first: Position,
  pub(super) by: Option<Member>,
}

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
pub(super) fn owe<Origin, O, D: Downstream<Origin, O>>(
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
pub(super) fn raise_flusher<D, Origin>(way: Downward<'_, D, Origin>, caught: &mut Vec<Caught>) {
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
pub(super) fn ended<D, Origin>(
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
pub(super) fn let_go_untold<Origin>(untold: Option<Owed<Origin>>, caught: &mut Vec<Caught>) {
  if let Some(untold) = untold {
    untold.let_go(caught);
  }
}

/// A generation's clone of the downstream, out of its cell for one poll or one mark. It goes back
/// on every path: an unwind's too, through its drop.
pub(super) struct Out<'c, D, Origin> {
  pub(super) way: Downward<'c, D, Origin>,
  clone: Option<D>,
  /// The waker it goes back with: that of a door's wait that may be pending in it, where one may
  /// be.
  pub(super) parked: Option<Waker>,
}

impl<'c, D, Origin> Out<'c, D, Origin> {
  /// The clone, taken out of `way`'s cell with the waker it rested with, for an act that names the
  /// item first received at `place`, where it names one. Where no clone rests there, the cell's own
  /// answer: it holds none, or it is closed.
  pub(super) fn of(way: Downward<'c, D, Origin>, place: Option<Position>) -> Taken<Self> {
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
  pub(super) fn flushing(way: Downward<'c, D, Origin>, waker: &Waker) -> Taken<(Self, Parks)> {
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
  pub(super) fn attend(
    &mut self,
    waker: &Waker,
    caught: &mut Vec<Caught>,
  ) -> Result<(), Box<dyn Any + Send>> {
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
  pub(super) fn spent(&mut self, caught: &mut Vec<Caught>) {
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
  pub(super) fn refused(mut self, caught: &mut Vec<Caught>) {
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
  pub(super) fn tell<O>(mut self, owed: Owed<Origin>, caught: &mut Vec<Caught>)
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
  pub(super) fn downstream(&mut self) -> &mut D {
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
  pub(super) fn put(mut self, caught: &mut Vec<Caught>) -> bool {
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
  pub(super) fn put_flushed(mut self, waiter: Option<Waker>, caught: &mut Vec<Caught>) -> bool {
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
  pub(super) fn vacate(mut self, caught: &mut Vec<Caught>) {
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
    #[cfg(test)]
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
pub(super) fn held_mark<Origin, O, D: Downstream<Origin, O>>(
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
pub(super) fn clean_parked_request(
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
pub(super) fn evict_request_cell(cell: &GenRequestCell, caught: &mut Vec<Caught>) -> bool {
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
pub(super) fn release_park_rejected(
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
pub(super) enum Parks {
  /// Nobody parks on it: the one-shot flush that follows a mark.
  Nobody,
  /// Its member does, with a waker that the waiter in the cell wakes already.
  Kept,
  /// Its member does, with a waker that the cell does not hold yet.
  Changed,
}

/// What one poll of `poll_flush` answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Flushed {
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
pub(super) fn flush<Origin, O, D: Downstream<Origin, O>>(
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
pub(super) fn emitted(ledger: &mut Ledger, at: usize) {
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
pub(super) fn finish_fenced<O>(emit: &mut Emit<O>) -> Result<(), EmitError<O>> {
  emit.step = EmitStep::Begin;
  match emit.output.take() {
    Some(output) => Err(EmitError::GivenUp(output)),
    None => Ok(()),
  }
}

/// Whether the downstream closed `lane` to this generation.
pub(super) fn is_lane_closed(closed: &[bool], lane: usize) -> bool {
  closed.get(lane).copied().unwrap_or(false)
}

/// The downstream answered closed for an item of `lane`: this generation asks it for that lane no
/// more.
pub(super) fn close_lane(closed: &mut [bool], lane: usize) {
  debug_assert!(
    lane < closed.len(),
    "an item's lane is one of its team's vocabulary"
  );
  if let Some(closed) = closed.get_mut(lane) {
    *closed = true;
  }
}

/// One door for settling a member's claim, shared by every place that settles a claim in a
/// member's turn.
///
/// The steps stand here in one order:
/// 1. **words** — take the claim (where the caller does not already hold it), read once whether
///    the claims were closed, run `blame` under an open reading, tell any stream that its item is
///    settling, and count the outcome in the tally;
/// 2. **reply** — settle the claim outside the lock under a catch, leave its mark owed in place,
///    and join what the stream left for the turn's boundary;
/// 3. **mark** — tell the item's `settled` mark on the member's downstream clone, or owe it to the
///    team's late marks;
/// 4. **drops** — hand back any word that closed claims displaced (so a door that flushes or
///    returns an answer does so first), or let it go under a catch in the unanswered helpers.
pub(super) struct Settling<'a, G: Claim, D> {
  pub(super) claims: &'a Claims<G>,
  pub(super) way: Downward<'a, D, G::Origin>,
  pub(super) after: &'a mut After<G::Origin>,
  pub(super) caught: &'a mut Vec<Caught>,
}

impl<G: Claim, D> Settling<'_, G, D> {
  /// Takes the claim at `at` and settles it through [`settle_taken`](Self::settle_taken). Answers
  /// `Err(own)` where no claim stood at `at`; otherwise whether the `settled` mark was told on the
  /// member's clone, and any word the claims' close handed back.
  pub(super) fn settle<T, O>(
    &mut self,
    at: usize,
    own: T,
    outcome: impl FnOnce(T) -> Outcome<G::Answer, G::Fault>,
    blame: impl FnOnce(&mut Vec<Caught>),
  ) -> Result<(bool, Option<T>), T>
  where
    D: Downstream<G::Origin, O>,
  {
    let Some(claim) = self.claims.take(at) else {
      return Err(own);
    };
    Ok(self.settle_taken::<T, O>(at, claim, own, outcome, blame))
  }

  /// Settles `claim`, already taken from `at`: words, reply, and mark, in order. Answers whether
  /// the `settled` mark was told on the member's clone, and any word the claims' close handed
  /// back.
  pub(super) fn settle_taken<T, O>(
    &mut self,
    at: usize,
    claim: Guarded<G>,
    own: T,
    outcome: impl FnOnce(T) -> Outcome<G::Answer, G::Fault>,
    blame: impl FnOnce(&mut Vec<Caught>),
  ) -> (bool, Option<T>)
  where
    D: Downstream<G::Origin, O>,
  {
    let Settlement {
      mark, own, after, ..
    } = self.claims.settle_taken(
      at,
      claim,
      own,
      outcome,
      blame,
      &self.way.record.tally,
      self.caught,
    );
    self.after.join(after);
    let marked = settled_mark::<G, O, D>(self.way, self.claims, at, mark, self.caught);
    (marked, own)
  }

  /// Takes and settles `at` with an unanswered outcome and lets go of any word that closed claims
  /// handed back, under a catch: words, reply, mark, drops. Answers `None` where no claim stood at
  /// `at`; otherwise whether the `settled` mark was told on the member's clone.
  pub(super) fn settle_unanswered<O>(
    &mut self,
    at: usize,
    outcome: Unanswered<G::Fault>,
    blame: impl FnOnce(&mut Vec<Caught>),
  ) -> Option<bool>
  where
    D: Downstream<G::Origin, O>,
  {
    let (marked, own) = self
      .settle::<_, O>(at, outcome, Outcome::Unanswered, blame)
      .ok()?;
    if let Some(own) = own {
      let_go(own, CallbackKind::Drop, self.caught);
    }
    Some(marked)
  }

  /// Settles `claim`, already taken from `at`, with an unanswered outcome and lets go of any word
  /// that closed claims handed back, under a catch: words, reply, mark, drops.
  pub(super) fn settle_taken_unanswered<O>(
    &mut self,
    at: usize,
    claim: Guarded<G>,
    outcome: Unanswered<G::Fault>,
  ) -> bool
  where
    D: Downstream<G::Origin, O>,
  {
    let (marked, own) = self.settle_taken::<_, O>(at, claim, outcome, Outcome::Unanswered, |_| {});
    if let Some(own) = own {
      let_go(own, CallbackKind::Drop, self.caught);
    }
    marked
  }
}
