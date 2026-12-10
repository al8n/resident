//! A member's identity: its place in its team, and which state of that place; and its side of a
//! turn's doors.

use core::{
  any::Any,
  cell::RefCell,
  fmt, mem,
  panic::AssertUnwindSafe,
  task::{Context, Poll, Waker},
};
use std::panic::catch_unwind;

use crate::{
  AlreadySettled, CallbackKind, Claim, Downstream, DownstreamClosed, EmitError, Outcome, Parent,
  cell::{DownstreamCell, Taken},
  claim::{Claims, discard, let_go},
  ledger::{Input, Ledger},
  work::{Doors, Emit},
};

/// A member's place in its team: from 0 to the team's width, less one.
///
/// It names a place, and outlives the states built there: a rebuilt member keeps its index, and
/// takes the next [`Generation`]. Its `Display` is the number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MemberIndex(u32);

impl MemberIndex {
  /// The number.
  #[allow(dead_code, reason = "driven from step 2")]
  pub(crate) const fn get(self) -> u32 {
    self.0
  }

  /// The place `index`.
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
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
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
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
  #[allow(dead_code, reason = "called from the supervisor, which step 2 drives")]
  pub(crate) const fn new(index: MemberIndex, generation: Generation) -> Self {
    Self { index, generation }
  }
}

/// One caught panic of a caller's own call, with the call's name.
#[allow(dead_code, reason = "driven from step 2")]
pub(crate) struct Caught {
  /// The call that panicked.
  pub(crate) call: CallbackKind,
  /// What it panicked with.
  pub(crate) payload: Box<dyn Any + Send>,
}

/// One of the three marks a downstream is told of an item.
#[allow(dead_code, reason = "driven from step 2")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mark {
  /// The item is in a member's hands now.
  Begun,
  /// The item left those hands unsettled, and waits to be taken again.
  Requeued,
  /// The item emits nothing more.
  Settled,
}

/// What an item lent to a turn is filed under: the member's own copy of its claim's origin, made
/// at the send, and where it was first received.
#[allow(dead_code, reason = "driven from step 2")]
pub(crate) struct Filed<Origin> {
  origin: Origin,
  /// Its lane's index, in the caller's vocabulary, and its ordinal there.
  first: (usize, u64),
}

#[allow(dead_code, reason = "driven from step 2")]
impl<Origin> Filed<Origin> {
  /// The parent the item's outputs, and its marks, are filed under.
  fn parent(&self) -> Parent<'_, Origin> {
    Parent::filed(&self.origin, self.first)
  }
}

/// A generation's clone of the downstream, out of its cell for one poll or one mark. It goes back
/// on every path: an unwind's too, through its drop.
#[allow(dead_code, reason = "driven from step 2")]
struct Out<'c, D> {
  cell: &'c DownstreamCell<D>,
  clone: Option<D>,
  /// The word it goes back with: whether a door's wait may be pending in it.
  parked: bool,
}

#[allow(dead_code, reason = "driven from step 2")]
impl<'c, D> Out<'c, D> {
  /// The clone, taken out of `cell` with the word it rested with. `None` where the cell is empty,
  /// or closed.
  fn of(cell: &'c DownstreamCell<D>) -> Option<Self> {
    match cell.take() {
      Taken::Held((clone, parked)) => Some(Self {
        cell,
        clone: Some(clone),
        parked,
      }),
      Taken::Nothing | Taken::Closed => None,
    }
  }

  /// The clone.
  fn downstream(&mut self) -> &mut D {
    self
      .clone
      .as_mut()
      .expect("a clone that is out stays out until it goes back")
  }

  /// Puts the clone back, with `parked`. A cell that was closed meanwhile hands it back: it is let
  /// go under a catch, and what its drop panicked with goes into `caught`, as a `Drop`.
  fn put(mut self, parked: bool, caught: &mut Vec<Caught>) {
    if let Some(clone) = self.clone.take()
      && let Err(clone) = self.cell.put(clone, parked)
    {
      let_go(clone, CallbackKind::Drop, caught);
    }
  }
}

impl<D> Drop for Out<'_, D> {
  /// An unwind out of the downstream's own code: the clone goes back with the word it holds, or,
  /// where its cell was closed meanwhile, is let go under a catch, with nobody to tell.
  fn drop(&mut self) {
    if let Some(clone) = self.clone.take()
      && let Err(clone) = self.cell.put(clone, self.parked)
    {
      discard(clone);
    }
  }
}

/// Tells the downstream `mark` of the item that `parent` names: the clone is taken out of `cell`,
/// the mark is called under a catch, and the clone goes back with the word it came out with. A cell
/// that is empty or closed tells no mark: a member whose cells were closed tells the downstream
/// nothing more. Answers whether a mark was told.
///
/// `parent` is read once the clone is out, and only then. A mark that panics goes into `caught`,
/// as a `Mark`.
#[allow(dead_code, reason = "driven from step 2")]
pub(crate) fn mark<'p, Origin: 'p, O, D: Downstream<Origin, O>>(
  cell: &DownstreamCell<D>,
  mark: Mark,
  parent: impl FnOnce() -> Parent<'p, Origin>,
  caught: &mut Vec<Caught>,
) -> bool {
  let Some(mut out) = Out::of(cell) else {
    return false;
  };
  let parent = parent();
  let clone = out.downstream();
  // The closure holds the clone alone, and the clone goes back whatever the mark did.
  let told = catch_unwind(AssertUnwindSafe(|| match mark {
    Mark::Begun => clone.begun(parent),
    Mark::Requeued => clone.requeued(parent),
    Mark::Settled => clone.settled(parent),
  }));
  if let Err(payload) = told {
    caught.push(Caught {
      call: CallbackKind::Mark,
      payload,
    });
  }
  let parked = out.parked;
  out.put(parked, caught);
  true
}

/// One poll of the downstream's `poll_flush`, with the flusher's waker, so that what a mark made
/// ready below does not wait for the turn's end. The clone is out for that one poll, and goes back
/// with the word it came out with. A cell that is empty or closed polls nothing.
#[allow(dead_code, reason = "driven from step 2")]
pub(crate) fn flush_once<Origin, O, D: Downstream<Origin, O>>(
  cell: &DownstreamCell<D>,
  flusher: &Waker,
  caught: &mut Vec<Caught>,
) {
  if let Some(out) = Out::of(cell) {
    let parked = out.parked;
    let _ = flush::<Origin, O, D>(out, &mut Context::from_waker(flusher), parked, caught);
  }
}

/// One poll of the downstream's `poll_flush` on the clone that `out` holds, under a catch; then the
/// clone goes back, with `parked`. A panic there goes into `caught`, as a `PollFlush`, and reads as
/// `Ready`.
#[allow(dead_code, reason = "driven from step 2")]
fn flush<Origin, O, D: Downstream<Origin, O>>(
  mut out: Out<'_, D>,
  cx: &mut Context<'_>,
  parked: bool,
  caught: &mut Vec<Caught>,
) -> Poll<()> {
  let clone = out.downstream();
  // The closure holds the clone alone, and the clone goes back whatever the poll did.
  let polled = catch_unwind(AssertUnwindSafe(|| clone.poll_flush(cx)));
  out.put(parked, caught);
  match polled {
    Ok(poll) => poll,
    Err(payload) => {
      caught.push(Caught {
        call: CallbackKind::PollFlush,
        payload,
      });
      Poll::Ready(())
    }
  }
}

/// A member's side of a turn's doors: its ledger, its claims, the generation's downstream cell,
/// what each item is filed under, the flusher's waker, and what a caller's code panicked with at
/// those doors.
#[allow(dead_code, reason = "driven from step 2")]
pub(crate) struct MemberDoors<'t, G: Claim, D> {
  ledger: &'t mut Ledger,
  claims: &'t Claims<G>,
  downstream: &'t DownstreamCell<D>,
  /// What each item lent to the turn is filed under, at its place.
  filed: &'t [Filed<G::Origin>],
  /// Raises the team's flusher.
  flusher: &'t Waker,
  /// What a caller's code panicked with, at these doors, each under the name of its call. It is
  /// the member's own, and shared with nobody: `is_withdrawn` has `&self`.
  caught: RefCell<Vec<Caught>>,
}

#[allow(dead_code, reason = "driven from step 2")]
impl<'t, G: Claim, D> MemberDoors<'t, G, D> {
  /// The doors of one turn of `ledger`'s, over `claims`; its outputs go downstream through the clone
  /// that rests in `downstream`, each filed under its item's place in `filed`.
  pub(crate) fn new(
    ledger: &'t mut Ledger,
    claims: &'t Claims<G>,
    downstream: &'t DownstreamCell<D>,
    filed: &'t [Filed<G::Origin>],
    flusher: &'t Waker,
  ) -> Self {
    Self {
      ledger,
      claims,
      downstream,
      filed,
      flusher,
      caught: RefCell::new(Vec::new()),
    }
  }

  /// Takes out what a caller's code panicked with at these doors, each with the name of its call,
  /// for whoever tells the observer.
  pub(crate) fn caught(&mut self) -> Vec<Caught> {
    mem::take(self.caught.get_mut())
  }
}

impl<O, G: Claim, D: Downstream<G::Origin, O>> Doors<O, G::Answer> for MemberDoors<'_, G, D> {
  fn is_answered(&self, at: usize) -> bool {
    !self.claims.holds(at)
  }

  /// A caller's `is_withdrawn` that panics reads `false`, and its payload is kept under that
  /// call's name: no code of a claim's unwinds a body. A withdrawal reads `true` only where the
  /// claim is still unsettled after the reading: a settlement by the supervisor during the reading
  /// comes first, and a `settle` that the reading made, where its claim came back to a closed cell,
  /// is kept under its own name.
  fn is_withdrawn(&self, at: usize) -> bool {
    let mut settled = Vec::new();
    let read = catch_unwind(AssertUnwindSafe(|| {
      self.claims.read(at, &mut settled, G::is_withdrawn)
    }));
    let mut caught = self.caught.borrow_mut();
    caught.append(&mut settled);
    match read {
      Ok(withdrawn) => withdrawn == Some(true) && self.claims.holds(at),
      Err(panic) => {
        caught.push(Caught {
          call: CallbackKind::IsWithdrawn,
          payload: panic,
        });
        false
      }
    }
  }

  /// ONE take: looking first and taking afterwards would leave room for the supervisor to settle
  /// the claim in between, and both would then say that they settled it. The claim is settled, and
  /// then its `settled` mark is told; then one poll of the flush follows, so that what the mark made
  /// ready below does not wait for the turn's end.
  fn answer(&mut self, at: usize, answer: G::Answer) -> Result<(), AlreadySettled<G::Answer>> {
    let Some(claim) = self.claims.take(at) else {
      return Err(AlreadySettled::new(answer));
    };
    let caught = self.caught.get_mut();
    claim.settle(Outcome::Answered(answer), caught);
    let filed = self.filed;
    mark::<G::Origin, O, D>(
      self.downstream,
      Mark::Settled,
      || filed[at].parent(),
      caught,
    );
    flush_once::<G::Origin, O, D>(self.downstream, self.flusher, caught);
    // Empty, and so with nothing allocated: an answer calls for nothing.
    let mut recorded = Vec::new();
    self.ledger.handle(Input::Answered(at), &mut recorded);
    debug_assert!(
      recorded.is_empty(),
      "an answer is recorded, and calls for nothing"
    );
    Ok(())
  }

  /// One poll of `emit`: a refusal touches nothing, `send` follows a `poll_ready` that answers
  /// `Ready` in the same poll, and the clone goes back to its cell on every path.
  fn poll_emit(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Poll<Result<(), EmitError<O>>> {
    let at = emit.at;
    let out = match emit.output.take() {
      // The output is sent: what its send made ready is flushed. A cell closed by now flushes
      // nothing.
      None => match Out::of(self.downstream) {
        Some(out) => out,
        None => return Poll::Ready(Ok(())),
      },
      Some(output) => {
        if !self.claims.holds(at) {
          return Poll::Ready(Err(EmitError::Answered(output)));
        }
        let Some(mut out) = Out::of(self.downstream) else {
          return Poll::Ready(Err(EmitError::Stopping(output)));
        };
        let caught = self.caught.get_mut();
        if !mem::replace(&mut emit.polled, true) && out.parked {
          // An earlier door left its wait in this clone: this door polls a fresh one.
          let fresh = D::clone(out.downstream());
          let left = mem::replace(out.downstream(), fresh);
          out.parked = false;
          let_go(left, CallbackKind::Drop, caught);
        }
        let filed = self.filed;
        let parent = filed[at].parent();
        // Should the downstream's own code unwind, the clone goes back as one that a wait may be
        // pending in.
        out.parked = true;
        match out.downstream().poll_ready(cx, parent) {
          Poll::Pending => {
            emit.output = Some(output);
            out.put(true, caught);
            return Poll::Pending;
          }
          Poll::Ready(Err(fairlane::Closed)) => {
            out.put(false, caught);
            return Poll::Ready(Err(EmitError::Closed(output)));
          }
          Poll::Ready(Ok(())) => {}
        }
        if let Err(DownstreamClosed(output)) = out.downstream().send(parent, output) {
          out.put(false, caught);
          return Poll::Ready(Err(EmitError::Closed(output)));
        }
        // Empty, and so with nothing allocated: an output sent is recorded, and calls for nothing.
        let mut recorded = Vec::new();
        self.ledger.handle(Input::Emitted(at), &mut recorded);
        debug_assert!(
          recorded.is_empty(),
          "an output sent is recorded, and calls for nothing"
        );
        out
      }
    };
    flush::<G::Origin, O, D>(out, cx, false, self.caught.get_mut())
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
