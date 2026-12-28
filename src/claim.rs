//! One item's obligation, and how the crate holds the claims it keeps.

use core::{any::Any, convert::Infallible, fmt, mem, panic::AssertUnwindSafe};
use std::{
  collections::VecDeque,
  panic::{catch_unwind, resume_unwind},
};

use packvec::Utf8Bytes;

use crate::{
  CallbackKind, Displacement, Fate, Fingerprint, Outcome, Unanswered,
  cell::{DownstreamCell, LateMarks, Moved, Owed},
  entry::{After, One, Position, Spent, Streamed},
  member::Caught,
  quarantine::Quarantine,
  sync::{Arc, AtomicBool, AtomicUsize, Mutex, Ordering, lock},
  team::Tally,
};

/// One item's obligation, which the caller implements: it is consumed by the item's one outcome.
///
/// Its methods, its drop, and its origin's are [caller code](crate#caller-code).
pub trait Claim: Send + 'static {
  /// What settles the item: the body's own word.
  type Answer;
  /// A failure of the body's that is not one item's.
  type Fault;
  /// What an output made from the item is filed under.
  type Origin: Clone + Send + Sync + 'static;

  /// What an output made from the item is filed under.
  ///
  /// It is called once for each item, where the item is sent, on the sender's own thread. The team
  /// keeps what it answers, clones it once there, and drops each copy under a catch. A panic in it,
  /// or in that clone, unwinds through the sender's own call, and the claim is dropped unsettled:
  /// the item, the claim and what `origin` answered are each dropped under a catch first, and the
  /// send's unit of room is given back after them.
  ///
  /// One copy is kept past its item's `settled`: that of the last item that a member worked, or, in
  /// a keyed team, that each open stream's member worked, until the next one is worked or the team
  /// stops. What a [`finish`](crate::Work::finish) sends is filed under it.
  fn origin(&self) -> Self::Origin;

  /// Whether the caller let go of the item. A withdrawn item that has not been worked yet reads
  /// [`Withdrawn`](crate::Unanswered::Withdrawn).
  fn is_withdrawn(&self) -> bool {
    false
  }

  /// Reports the item's one outcome. It must not block. An answer is reported inside the body's own
  /// call: one that hangs there is taken for a body that hangs, and where the call has one other item
  /// in hand, and no more, that item is blamed for it and quarantined.
  ///
  /// A claim is settled before the node below is told [`settled`](crate::Downstream::settled) for
  /// its item. At a loss or a stop it may be settled while an output of its item is still on its
  /// way below: what the item sent is complete only at its `settled`.
  fn settle(self, outcome: Outcome<Self::Answer, Self::Fault>);
}

/// Drops a caught panic's payload, and each payload that its drop panics with in turn, each under
/// a catch of its own, until one drop ends without a panic.
///
/// A payload whose drop panics hands over a payload of its own, which may own something that only
/// its drop gives back: so none is forgotten, however long the chain.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) fn dispose(payload: Box<dyn Any + Send>) {
  let mut payload = payload;
  while let Err(again) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
    payload = again;
  }
}

/// Drops `value`, a value of the caller's, under a catch: its destructor is the caller's code. What
/// that drop panicked with goes into `caught`, under the name of `call`.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) fn let_go<T>(value: T, call: CallbackKind, caught: &mut Vec<Caught>) {
  // The closure owns `value` alone: an unwind out of its drop leaves nothing half written.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
    caught.push(Caught::new(call, payload));
  }
}

/// Wakes `waker`, which is not the crate's own code, or which wakes a runtime's, under a catch:
/// what the wake panicked with goes into `caught`, as a `Waker`.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) fn wake_caught(waker: &core::task::Waker, caught: &mut Vec<Caught>) {
  // The closure wakes the waker alone, and touches nothing of the crate's.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(|| waker.wake_by_ref())) {
    caught.push(Caught::new(CallbackKind::Waker, payload));
  }
}

/// Drops `value` under a catch, where nobody is there to be told: what its drop panicked with is
/// disposed of.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) fn discard<T>(value: T) {
  // The closure owns `value` alone: an unwind out of its drop leaves nothing half written.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
    dispose(payload);
  }
}

/// A caught panic's message, as text: a payload that is a `&'static str` or a `String`. Any other
/// payload reads the empty text.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) fn message(payload: &(dyn Any + Send)) -> Utf8Bytes {
  #[cfg(feature = "tracing")]
  if let Some(several) = payload.downcast_ref::<crate::traced::Payloads>() {
    return several.first().map_or_else(Utf8Bytes::new, message);
  }
  if let Some(message) = payload.downcast_ref::<&'static str>() {
    Utf8Bytes::from_static(message)
  } else if let Some(message) = payload.downcast_ref::<String>() {
    Utf8Bytes::copy_from_str(message)
  } else {
    Utf8Bytes::new()
  }
}

/// `claim`, and what its `origin` answered, read once.
///
/// The call is the sender's own, and is not caught: where it unwinds, the claim is dropped under a
/// catch, unsettled, with nobody to tell, and only then does its panic go on, as it was. So no drop
/// of the caller's runs inside that unwind, where a second panic would abort the process.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
fn origin_of<G: Claim>(claim: G) -> (G, G::Origin) {
  // The closure reads the claim, which stays this door's to let go, and writes nothing.
  match catch_unwind(AssertUnwindSafe(|| claim.origin())) {
    Ok(origin) => (claim, origin),
    Err(panic) => {
      discard(claim);
      resume_unwind(panic)
    }
  }
}

/// A claim that reads `Dropped` if it is let go: the backstop. Every claim the crate holds rests in
/// one, with what its outputs are filed under, and where its item was first received: so whoever
/// settles it tells its mark with no call into the caller's code but the mark itself.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Guarded<G: Claim> {
  /// `None` once it was settled, or handed back.
  claim: Option<G>,
  /// What its `origin` answered at the send: `None` once the guard was taken apart.
  origin: Option<G::Origin>,
  /// Where the item was first received, and how it stands to its stream, where it has one.
  first: Option<Position>,
  /// The item's stream, where it has one: written by whoever takes the item out of its queue, and
  /// never at the send.
  stream: Option<std::sync::Arc<dyn Streamed<G::Origin>>>,
  /// The item's fingerprint, as its first turn read it, before the turn's call: whoever blames the
  /// item from then on quarantines this, and calls no code of the body's. `None` before that turn,
  /// where the item has none, and in a team that quarantines nothing.
  print: Option<Box<Fingerprint>>,
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<G: Claim> Guarded<G> {
  /// Guards `claim`, and reads what its outputs are filed under: once, here. An `origin` that
  /// panics unwinds this call, as [`origin_of`] says.
  pub(crate) fn new(claim: G) -> Self {
    let (claim, origin) = origin_of(claim);
    Self {
      claim: Some(claim),
      origin: Some(origin),
      first: None,
      stream: None,
      print: None,
    }
  }

  /// Guards `claim` as [`new`](Self::new) does, and answers one copy of what its outputs are filed
  /// under beside it: the member's own. Both are made before the guard holds the claim, so that a
  /// clone that panics leaves the claim unsettled, as an `origin` that panics does.
  ///
  /// The clone is the sender's own call, and is not caught either: where it unwinds, the origin
  /// and the claim are each dropped under a catch of its own, with nobody to tell, and only then
  /// does its panic go on, as it was. So no drop of the caller's runs inside that unwind.
  pub(crate) fn with_copy(claim: G) -> (Self, G::Origin) {
    let (claim, origin) = origin_of(claim);
    // The closure reads the origin, which stays this door's to let go, and writes nothing.
    let copy = match catch_unwind(AssertUnwindSafe(|| origin.clone())) {
      Ok(copy) => copy,
      Err(panic) => {
        discard(origin);
        discard(claim);
        resume_unwind(panic)
      }
    };
    let guarded = Self {
      claim: Some(claim),
      origin: Some(origin),
      first: None,
      stream: None,
      print: None,
    };
    (guarded, copy)
  }

  /// What the item's outputs are filed under.
  pub(crate) const fn origin(&self) -> &G::Origin {
    self
      .origin
      .as_ref()
      .expect("a guard holds its origin until it is taken apart")
  }

  /// Where the item was first received. `None` until then.
  pub(crate) const fn first(&self) -> Option<Position> {
    self.first
  }

  /// The item's fingerprint, where its first turn read one.
  fn fingerprint(&self) -> Option<Fingerprint> {
    self.print.as_deref().copied()
  }

  /// The item, which has no stream, was received at `ordinal` of `lane`, a lane of the caller's.
  /// Only its first receive is kept.
  pub(crate) fn receive<L: fairlane::Lane>(&mut self, lane: L, ordinal: u64) {
    if self.first.is_none() {
      self.first = Some(Position::in_lane(lane.index(), ordinal));
    }
  }

  /// The item, one of `stream`'s, came out of its stream's queue, where it stood at `at`.
  pub(crate) fn place(&mut self, at: Position, stream: std::sync::Arc<dyn Streamed<G::Origin>>) {
    debug_assert!(self.first.is_none(), "a stream's item is taken once");
    self.first = Some(at);
    self.stream = Some(stream);
  }

  /// The claim, for a reading: whether its caller let go.
  fn claim(&self) -> &G {
    self
      .claim
      .as_ref()
      .expect("a guarded claim leaves its guard only inside its settle and inside its drop")
  }

  /// Settles the claim with `outcome`, counted in `into`, and then lets its mark go, untold, each
  /// under a catch: what either panicked with goes into `caught`, under the name of its call.
  pub(crate) fn settle(
    self,
    outcome: Outcome<G::Answer, G::Fault>,
    into: &Tally,
    caught: &mut Vec<Caught>,
  ) {
    let (owed, after) = self.settle_for_mark(outcome, into, true, caught);
    owed.let_go(caught);
    after.let_go(caught);
  }

  /// Settles the claim with `outcome`, under a catch, as [`settle`](Self::settle) does, and hands
  /// back its `settled` mark, which carries that outcome's fate: whoever takes it tells it, or lets
  /// it go. `counts`: the item came to a turn.
  ///
  /// The item's stream, where it has one, hears of it BEFORE the claim's `settle`: so a caller that
  /// is answered finds the stream's place in the table given back. What the table's answer leaves
  /// is handed back beside the mark, and is finished once the mark is told.
  ///
  /// The outcome is counted in `into`, the team's own, on the line before the claim's `settle`: so
  /// whoever that call answers finds it counted.
  pub(crate) fn settle_for_mark(
    mut self,
    outcome: Outcome<G::Answer, G::Fault>,
    into: &Tally,
    counts: bool,
    caught: &mut Vec<Caught>,
  ) -> (Owed<G::Origin>, After<G::Origin>) {
    let kind = outcome.kind();
    let at = self.first.unwrap_or_default();
    let stream = self.stream.take();
    let after = stream.as_ref().map_or_else(After::default, |stream| {
      stream.settling(at, kind, counts, caught)
    });
    let claim = self.claim.take().expect("a guarded claim is settled once");
    into.add(kind);
    // The closure owns the claim and its outcome alone: an unwind out of the caller's `settle`
    // leaves nothing of the crate's half written.
    if let Err(payload) = catch_unwind(AssertUnwindSafe(move || claim.settle(outcome))) {
      caught.push(Caught::new(CallbackKind::Settle, payload));
    }
    let origin = self
      .origin
      .take()
      .expect("a guard holds its origin until it is taken apart");
    let owed = Owed::Settled {
      origin,
      at,
      fate: Fate::of(kind),
      counts,
      stream,
    };
    (owed, after)
  }

  /// The claim, out of its guard, unsettled: nobody settles it here, and its drop reads nothing.
  /// Its origin is let go under a catch, and what that drop panicked with goes into `caught`.
  pub(crate) fn into_claim(mut self, caught: &mut Vec<Caught>) -> G {
    let claim = self
      .claim
      .take()
      .expect("a guarded claim leaves its guard once");
    if let Some(origin) = self.origin.take() {
      let_go(origin, CallbackKind::Drop, caught);
    }
    claim
  }
}

impl<G: Claim> Drop for Guarded<G> {
  /// Never unwinds: the claim reads `Dropped`, in no count, and its origin, and its handle on its
  /// stream, are let go, each under a catch. The stream hears nothing: its fate is never told.
  fn drop(&mut self) {
    if let Some(claim) = self.claim.take()
      && let Err(caught) = catch_unwind(AssertUnwindSafe(move || {
        claim.settle(Outcome::Unanswered(Unanswered::Dropped));
      }))
    {
      dispose(caught);
    }
    if let Some(origin) = self.origin.take() {
      discard(origin);
    }
    if let Some(stream) = self.stream.take() {
      discard(stream);
    }
  }
}

/// One turn's claims, one place for each item, shared by a member and its supervisor's driver.
///
/// Beside the lock, one flag says whether the claims were closed: [`close`](Self::close) sets it
/// under the lock, and a member that settles a claim it took reads it, `SeqCst`, just before its
/// settle (see [`settle_taken`](Self::settle_taken)).
///
/// A claim that its member settled leaves its `settled` mark owed in its place, under the lock,
/// before that settle returns; the lock then decides, once, who tells it. Its member takes it, once
/// it holds its clone out for an act that names the item, and tells it on that clone; or, where its
/// cell holds no clone, it moves the mark to the team's late marks through that cell, under this
/// lock, then the cell's, then the late marks'. The close takes every mark that is still owed, and
/// the driver tells each at once, or leaves it in the cell for the act in flight that names its
/// item. So no instant lies between a settle and a place where a reclaim, or the flusher's last
/// drain, finds its mark.
///
/// No code of a caller's runs under its lock, where a door unwinds too. A caller's code is a
/// claim's `settle`, `origin`, `is_withdrawn` and destructor, an origin's clone and destructor, a
/// payload's destructor, and a body's: here, a claim's four, and its origin's destructor. So under
/// the lock no door can unwind while a claim it moved is held by anything but its own locals, which
/// an unwind drops after the lock.
///
/// The global allocator is not a caller's code. A door may allocate under the lock, as std's own
/// collections do: an allocation that fails aborts, and never unwinds.
/// Cloning the outcome that closed the cell allocates there, for one.
///
/// The close takes the quarantine's lock inside its own, where a blame closes the claims. No door
/// of the quarantine's takes another.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Claims<G: Claim> {
  book: Mutex<Book<G>>,
  /// Whether the claims were closed: set under the lock, by the close.
  closed: AtomicBool,
}

/// What a member's settle of a claim it took answers: the fate the claim was settled with, where
/// its `settled` mark waits to be told, and the member's own word, where the claims' close stood
/// in its place.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Settlement<Origin, T> {
  /// The fate of the outcome the claim was settled with.
  pub(crate) fate: Fate,
  /// Where its `settled` mark waits to be told.
  pub(crate) mark: Owing<Origin>,
  /// The member's own word, handed back: the claims were closed by the time it was read, and the
  /// claim was settled with the outcome that closed them.
  pub(crate) own: Option<T>,
  /// What the item's stream left to be finished, once the mark is told.
  pub(crate) after: After<Origin>,
}

/// Where a settled claim's `settled` mark waits to be told.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) enum Owing<Origin> {
  /// In the claim's own place: whoever takes it from there tells it, the member that settled the
  /// claim or the claims' close. This is where the item was first received, which the member's act
  /// names.
  InPlace(Position),
  /// The claims were closed before the mark found its place: the member that settled the claim
  /// tells it, or owes it to the team.
  Held(Owed<Origin>),
}

/// The claims' two states: open, with a place for each item of the turn; or closed by a
/// settlement, with the outcome that closed them.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
enum Book<G: Claim> {
  /// Open: a place for each item of the turn, and how many of those places hold a claim that is
  /// unsettled, at rest or out for a reading. The lend sets the count; a take of a claim that rests
  /// moves it down by one; a reading, a mark owed in its place, its take and a compaction leave it
  /// as it is. So a reading of the count walks no place.
  ///
  /// And the team's quarantine, once the member's hands were made over these claims: where a blame
  /// that closes them puts its item's fingerprint.
  Open {
    spots: Vec<Spot<G>>,
    unsettled: usize,
    quarantine: Option<Arc<Quarantine>>,
  },
  Closed(Unanswered<Infallible>),
}

/// One item's place.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
enum Spot<G: Claim> {
  /// The claim rests here.
  Resting(Guarded<G>),
  /// Its member has it out, for a reading. The item's fingerprint stays, where it has one.
  Out(Option<Fingerprint>),
  /// It was taken: whoever took it settles it.
  Taken,
  /// Its member settled it, and its `settled` mark is owed here: until the member takes it, to tell
  /// it, or the claims' close takes it, for the driver to tell.
  Owed(Owed<G::Origin>),
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<G: Claim> Claims<G> {
  /// Claims that are open, and empty.
  pub(crate) fn new() -> Self {
    Self {
      book: Mutex::new(Book::Open {
        spots: Vec::new(),
        unsettled: 0,
        quarantine: None,
      }),
      closed: AtomicBool::new(false),
    }
  }

  /// From now on a blame that closes these claims puts its item's fingerprint into `quarantine`.
  /// Nothing, where they are closed.
  pub(crate) fn blame_into(&self, quarantine: Arc<Quarantine>) {
    if let Book::Open {
      quarantine: into, ..
    } = &mut *lock(&self.book)
    {
      *into = Some(quarantine);
    }
  }

  /// Each of `prints` goes with the claim that rests at its place, which its item's first turn has
  /// read it for. It empties the list, and changes nothing where the cell is closed.
  pub(crate) fn keep_prints(&self, prints: &mut Vec<(usize, Box<Fingerprint>)>) {
    let mut book = lock(&self.book);
    for (at, print) in prints.drain(..) {
      if let Book::Open { spots, .. } = &mut *book
        && let Some(Spot::Resting(claim)) = spots.get_mut(at)
      {
        claim.print = Some(print);
      }
    }
  }

  /// The fingerprint that the claim which rests at `at` has. `None` where it has none, and where no
  /// claim rests there.
  pub(crate) fn fingerprint(&self, at: usize) -> Option<Fingerprint> {
    match &*lock(&self.book) {
      Book::Open { spots, .. } => match spots.get(at) {
        Some(Spot::Resting(claim)) => claim.fingerprint(),
        Some(Spot::Out(_) | Spot::Taken | Spot::Owed(_)) | None => None,
      },
      Book::Closed(_) => None,
    }
  }

  /// Lends `claims` to the cell. Open: the places of the turn before give way, the claims are
  /// moved out of `claims` to rest in places 0 to n − 1, and it answers `None`. Closed: `claims`
  /// is left as it is, and it answers what [`past_the_close`] says of the outcome that closed the
  /// cell: none of them rests here, and whoever brought them hands them to the team's
  /// [`LateLends`], unsettled, with that answer. Whether the cell is closed is read under the lock,
  /// where the close writes it.
  pub(crate) fn lend(&self, claims: &mut Vec<Guarded<G>>) -> Option<Unanswered<Infallible>> {
    // A closed cell answers before any room is made, so that its `lend` cannot fail, whatever the
    // count of the claims it leaves where they are.
    if let Some(outcome) = self.closing_outcome() {
      return Some(outcome);
    }
    // The room is made outside the lock: a reservation that panics unwinds with every claim
    // still in `claims`. Under the lock the claims move into room that is already there, which
    // neither allocates nor unwinds.
    let mut places = Vec::with_capacity(claims.len());
    let before = {
      let mut book = lock(&self.book);
      match &mut *book {
        Book::Open {
          spots, unsettled, ..
        } => {
          places.extend(claims.drain(..).map(Spot::Resting));
          *unsettled = places.len();
          Ok(mem::replace(spots, places))
        }
        // A close that landed between the two looks.
        Book::Closed(outcome) => Err(past_the_close(outcome)),
      }
    };
    match before {
      Ok(before) => {
        debug_assert!(
          walk(&before).all(|spot| matches!(spot, Spot::Taken)),
          "the turn before settled every claim it was lent, and told every mark it owed"
        );
        let_go_of_spots(before);
        None
      }
      Err(outcome) => Some(outcome),
    }
  }

  /// Whether the claims were closed: their generation was reclaimed. One load, and no lock.
  pub(crate) fn is_closed(&self) -> bool {
    self.closed.load(Ordering::SeqCst)
  }

  /// What a claim reads that the close of the cell did not find there, as [`past_the_close`] says;
  /// `None` where the cell is open.
  fn closing_outcome(&self) -> Option<Unanswered<Infallible>> {
    let book = lock(&self.book);
    match &*book {
      Book::Open { .. } => None,
      Book::Closed(outcome) => Some(past_the_close(outcome)),
    }
  }

  /// The claim that rests at `at`, which leaves its place taken. `None` where none rests there:
  /// its place is out for a reading, or taken, or past the end, or the cell is closed. The first
  /// to take a claim settles it.
  pub(crate) fn take(&self, at: usize) -> Option<Guarded<G>> {
    let mut book = lock(&self.book);
    let Book::Open {
      spots, unsettled, ..
    } = &mut *book
    else {
      return None;
    };
    let spot = spots.get_mut(at)?;
    match mem::replace(spot, Spot::Taken) {
      Spot::Resting(claim) => {
        debug_assert!(*unsettled > 0, "a claim at rest is counted unsettled");
        *unsettled = unsettled.saturating_sub(1);
        Some(claim)
      }
      other => {
        *spot = other;
        None
      }
    }
  }

  /// Whether the claim at `at` is still unsettled: it rests there, or is out for a reading. `false`
  /// where it was settled, and in a closed cell.
  pub(crate) fn holds(&self, at: usize) -> bool {
    let book = lock(&self.book);
    match &*book {
      Book::Open { spots, .. } => {
        matches!(spots.get(at), Some(Spot::Resting(_) | Spot::Out(_)))
      }
      Book::Closed(_) => false,
    }
  }

  /// Reads the claim at `at` with `reading`, outside the lock: the claim is out for the reading,
  /// and its place is marked so. `None` where no claim rests at `at`.
  ///
  /// The claim comes back whatever `reading` does. A claim that comes back to a closed cell is
  /// settled at once, by the outcome that closed it, which is counted in `into`; what that `settle`
  /// panicked with goes into `caught`, under the name of its call; its `settled` mark is owed, and
  /// is handed to `owe`, with what the item's stream left to be finished. A panic of `reading` is
  /// raised again once the claim is back, and its mark handed on.
  pub(crate) fn read<R>(
    &self,
    at: usize,
    into: &Tally,
    caught: &mut Vec<Caught>,
    owe: impl FnOnce(Owed<G::Origin>, After<G::Origin>, &mut Vec<Caught>),
    reading: impl FnOnce(&G) -> R,
  ) -> Option<R> {
    let claim = {
      let mut book = lock(&self.book);
      let Book::Open { spots, .. } = &mut *book else {
        return None;
      };
      let spot = spots.get_mut(at)?;
      let print = match spot {
        Spot::Resting(claim) => claim.fingerprint(),
        Spot::Out(_) | Spot::Taken | Spot::Owed(_) => return None,
      };
      match mem::replace(spot, Spot::Out(print)) {
        Spot::Resting(claim) => claim,
        other => {
          *spot = other;
          return None;
        }
      }
    };
    let answer = catch_unwind(AssertUnwindSafe(|| reading(claim.claim())));
    let (displaced, closed) = {
      let mut book = lock(&self.book);
      match &mut *book {
        Book::Open { spots, .. } => match spots.get_mut(at) {
          Some(spot) => (Some(mem::replace(spot, Spot::Resting(claim))), None),
          None => (Some(Spot::Resting(claim)), None),
        },
        Book::Closed(outcome) => {
          // Cloned while the claim is still this door's local: a clone that unwound would drop
          // the claim after the lock is let go.
          let outcome = outcome.clone();
          (None, Some((claim, outcome)))
        }
      }
    };
    if let Some(displaced) = displaced {
      debug_assert!(
        matches!(displaced, Spot::Out(_)),
        "a claim out for a reading comes back to its own place"
      );
      drop(displaced);
    }
    if let Some((claim, outcome)) = closed {
      let outcome = Outcome::Unanswered(outcome.cast());
      let (owed, after) = claim.settle_for_mark(outcome, into, true, caught);
      owe(owed, after, caught);
    }
    match answer {
      Ok(answer) => Some(answer),
      Err(panic) => resume_unwind(panic),
    }
  }

  /// Drops the places that were taken: the claims left take positions 0, 1, … in their order. In
  /// a closed cell it does nothing. While a claim is out for a reading it does nothing either, and
  /// that is a defect of its caller's: a reading brings its claim back to the place it left.
  pub(crate) fn compact(&self) {
    let (out, gone) = {
      let mut book = lock(&self.book);
      match &mut *book {
        Book::Open { spots, .. } => {
          let out = walk(spots).any(|spot| matches!(spot, Spot::Out(_)));
          let mut gone = Vec::new();
          if !out {
            if walk(spots).any(|spot| matches!(spot, Spot::Owed(_))) {
              // A caller's defect: moved out under the lock, and let go after it, so that nothing
              // of a caller's is dropped here.
              let (kept, left): (Vec<_>, Vec<_>) = mem::take(spots)
                .into_iter()
                .partition(|spot| matches!(spot, Spot::Resting(_) | Spot::Out(_)));
              *spots = kept;
              gone = left;
            } else {
              spots.retain(|spot| !matches!(spot, Spot::Taken));
            }
          }
          (out, gone)
        }
        Book::Closed(_) => (false, Vec::new()),
      }
    };
    debug_assert!(
      !out,
      "no cell is compacted while a claim is out for a reading"
    );
    debug_assert!(
      gone.iter().all(|spot| matches!(spot, Spot::Taken)),
      "a member tells every mark it owes before its claims are compacted"
    );
    let_go_of_spots(gone);
  }

  /// Takes every claim that rests, and closes the cell with `outcome`, which settles a claim that
  /// is out too. One lent later, and one that its member took and settles after this close, read
  /// what [`past_the_close`] says. Every `settled` mark that is still owed in its place goes into
  /// `owed`, for the driver to tell: its member finds it gone, and tells nothing. A cell that is
  /// closed already answers nothing, and keeps its first outcome.
  ///
  /// Where `outcome` blames the item that it finds here, at rest or out, that item's fingerprint is
  /// quarantined first, where it has one: in this same hold, so that no caller hears of the blame,
  /// and no member of the close, before the content is quarantined.
  pub(crate) fn close(
    &self,
    outcome: Unanswered<Infallible>,
    owed: &mut Vec<Owed<G::Origin>>,
  ) -> Vec<Guarded<G>> {
    let spots = {
      let mut book = lock(&self.book);
      let Book::Open {
        spots, quarantine, ..
      } = &mut *book
      else {
        return Vec::new();
      };
      if let (Unanswered::Blamed(loss), Some(quarantine)) = (&outcome, &*quarantine) {
        for spot in walk(spots) {
          let print = match spot {
            Spot::Resting(claim) => claim.fingerprint(),
            Spot::Out(print) => *print,
            Spot::Taken | Spot::Owed(_) => None,
          };
          if let Some(print) = print {
            quarantine.add(print, loss.clone());
          }
        }
      }
      let spots = mem::take(spots);
      *book = Book::Closed(outcome);
      self.closed.store(true, Ordering::SeqCst);
      spots
    };
    // Sorted after the lock is let go: the list of what rests allocates, and an unwind from here
    // drops what it holds with no lock held.
    spots
      .into_iter()
      .filter_map(|spot| match spot {
        Spot::Resting(claim) => Some(claim),
        Spot::Owed(mark) => {
          owed.push(mark);
          None
        }
        Spot::Out(_) | Spot::Taken => None,
      })
      .collect()
  }

  /// Settles `claim`, which its member took from these claims at `at`, and answers where its
  /// `settled` mark waits: owed in that place, where the claims are still open once the claim is
  /// settled, and else the member's own. The mark finds its place under the lock, before this door
  /// returns.
  ///
  /// ONE reading of whether these claims were closed decides the blame, the outcome and the reply.
  /// - Clear: `blame` runs, with no lock of the claims' held, and the claim is settled with `own`,
  ///   which `outcome` makes an outcome. A close that lands after the reading leaves the member's
  ///   outcome, and its blame, standing together.
  /// - Set: `blame` does not run, and the claim is settled with what [`past_the_close`] says of the
  ///   outcome that closed the claims. `own` is handed back, for its caller to let go, or to hand
  ///   back to the body.
  ///
  /// It costs one atomic load; the lock, and a clone of the closing outcome, only where the flag is
  /// set. The outcome is counted in `into`, and the claim's `settle` and its origin's are caught, as
  /// [`Guarded::settle_for_mark`] says.
  #[allow(
    clippy::too_many_arguments,
    reason = "one act of the settling member's: what it settles, how, and what hears of it"
  )]
  pub(crate) fn settle_taken<T>(
    &self,
    at: usize,
    claim: Guarded<G>,
    own: T,
    outcome: impl FnOnce(T) -> Outcome<G::Answer, G::Fault>,
    blame: impl FnOnce(&mut Vec<Caught>),
    into: &Tally,
    caught: &mut Vec<Caught>,
  ) -> Settlement<G::Origin, T> {
    let closed = self.closed.load(Ordering::SeqCst);
    let closing = if closed { self.closing_outcome() } else { None };
    debug_assert!(
      !closed || closing.is_some(),
      "claims that read closed hold the outcome that closed them"
    );
    let (outcome, own) = match closing {
      Some(closing) => (Outcome::Unanswered(closing.cast()), Some(own)),
      None => {
        blame(caught);
        (outcome(own), None)
      }
    };
    let fate = Fate::of(outcome.kind());
    let (owed, after) = claim.settle_for_mark(outcome, into, true, caught);
    Settlement {
      fate,
      mark: self.owe_in_place(at, owed),
      own,
      after,
    }
  }

  /// Leaves `owed` in the place at `at`, which its member took, where the claims are still open.
  /// Answers where it waits: there, or with the member, where the claims were closed.
  fn owe_in_place(&self, at: usize, owed: Owed<G::Origin>) -> Owing<G::Origin> {
    let mut book = lock(&self.book);
    let Book::Open { spots, .. } = &mut *book else {
      return Owing::Held(owed);
    };
    let place = spots.get_mut(at);
    debug_assert!(
      matches!(place.as_deref(), Some(Spot::Taken)),
      "a settled claim's place is the one its member took"
    );
    match place {
      Some(spot) if matches!(spot, Spot::Taken) => {
        let first = owed.at();
        *spot = Spot::Owed(owed);
        Owing::InPlace(first)
      }
      _ => Owing::Held(owed),
    }
  }

  /// The `settled` mark owed at `at`, for its member to tell on the clone it holds out for an act
  /// that names the item. `None` where the claims' close took it first: the driver tells it.
  pub(crate) fn take_mark(&self, at: usize) -> Option<Owed<G::Origin>> {
    let mut book = lock(&self.book);
    let Book::Open { spots, .. } = &mut *book else {
      return None;
    };
    let spot = spots.get_mut(at)?;
    match mem::replace(spot, Spot::Taken) {
      Spot::Owed(owed) => Some(owed),
      other => {
        *spot = other;
        None
      }
    }
  }

  /// The `settled` mark owed at `at`, whose member found no clone in `cell` to tell it on: it joins
  /// `late` through that cell, whose lock is taken inside this one, and the late marks' lock inside
  /// that. So a close of the claims that comes after finds it among the late marks, and so does the
  /// flusher's last drain, which comes after every close; and the cell keeps when its generation
  /// last owed a mark. Answers what became of it: [`Moved::Nothing`] where the claims' close took
  /// it first, and the driver tells it; `None` where a clone rests in the cell again, refilled
  /// since the member looked, and the mark stays owed in its place, to be told on that clone.
  pub(crate) fn owe_mark<D>(
    &self,
    at: usize,
    cell: &DownstreamCell<D, G::Origin>,
    late: &LateMarks<G::Origin>,
  ) -> Option<Moved<G::Origin>> {
    let mut book = lock(&self.book);
    let Book::Open { spots, .. } = &mut *book else {
      return Some(Moved::Nothing);
    };
    let Some(spot) = spots.get_mut(at) else {
      return Some(Moved::Nothing);
    };
    match mem::replace(spot, Spot::Taken) {
      Spot::Owed(owed) => match cell.owe(owed, late) {
        Ok(moved) => Some(moved),
        Err(owed) => {
          *spot = Spot::Owed(owed);
          None
        }
      },
      other => {
        *spot = other;
        Some(Moved::Nothing)
      }
    }
  }

  /// How many claims are unsettled: at rest, or out for a reading. 0 in a closed cell. It reads the
  /// count kept beside the places, under the lock, and walks none of them: a sample's reading costs
  /// the same however large the turn before was.
  pub(crate) fn in_hand(&self) -> usize {
    let book = lock(&self.book);
    match &*book {
      Book::Open { unsettled, .. } => *unsettled,
      Book::Closed(_) => 0,
    }
  }
}

/// What a claim reads that the close of its member's claims did not find among them: one that the
/// member had taken by then, and settles after; or one that is lent later. A loss blames the one item
/// that was left as the claims were closed, and displaces every other.
fn past_the_close(outcome: &Unanswered<Infallible>) -> Unanswered<Infallible> {
  match outcome {
    Unanswered::Blamed(loss) => Unanswered::Displaced(Displacement::Lost(loss.clone())),
    outcome => outcome.clone(),
  }
}

/// The places of `spots`, for a walk of them: each door that walks the places walks them through
/// this, so that a law of the cost can count the places a door walks.
fn walk<G: Claim>(spots: &[Spot<G>]) -> core::slice::Iter<'_, Spot<G>> {
  #[cfg(all(test, not(loom)))]
  tests::walking(spots.len());
  spots.iter()
}

/// Lets go of places that a lend, or a compaction, moved out of the claims, once the lock is let
/// go: a claim that rests there reads `Dropped`, and a mark that is still owed there is let go,
/// untold, under a catch, each with nobody to tell. Neither is left by a member that settles every
/// claim it was lent, and tells every mark it owes.
fn let_go_of_spots<G: Claim>(spots: Vec<Spot<G>>) {
  for spot in spots {
    match spot {
      Spot::Resting(claim) => drop(claim),
      Spot::Owed(owed) => owed.discard(),
      Spot::Out(_) | Spot::Taken => {}
    }
  }
}

impl<G: Claim> Drop for Claims<G> {
  /// Never unwinds: a claim that still rests here reads `Dropped`, and a mark that is still owed
  /// here is let go, untold, each under a catch, with nobody to tell. Nobody shares the claims by
  /// now, so the book is read with no lock.
  fn drop(&mut self) {
    let book = self
      .book
      .get_mut()
      .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Book::Open { spots, .. } = book {
      let_go_of_spots(mem::take(spots));
    }
  }
}

impl<G: Claim> fmt::Debug for Claims<G> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Claims").finish_non_exhaustive()
  }
}

/// A claim that was handed to the team, unsettled, with its outcome: by a member whose lend found
/// its claims closed; or by whoever closed a stream, and drained its queue. Whoever works it off
/// settles it with that outcome, and tells its `settled` mark. Let go before anybody did, as at the
/// team's finish, it is settled with that outcome all the same, under a catch, with no mark: its
/// drop never unwinds.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct Unlent<G: Claim> {
  /// `None` once it was settled.
  claim: Option<Guarded<G>>,
  /// What goes once its mark is told: a drained item's payload, and the member's copy of its
  /// origin. A member lets go of its own: there it holds nothing.
  rest: Spent,
  outcome: Unanswered<Infallible>,
  /// Whether the item came to a turn: a member's take did, and a drained item did not.
  counts: bool,
}

/// What an item's settle answers: its `settled` mark, to be told; what its stream left, to be
/// finished once the mark is told; and what goes last.
pub(crate) type Settled<Origin> = (Owed<Origin>, After<Origin>, Spent);

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<G: Claim> Unlent<G> {
  /// The item that whoever closed its stream drained from its queue: it came to no turn, and reads
  /// `outcome`.
  pub(crate) fn drained<I: Send + 'static>(
    item: I,
    claim: Guarded<G>,
    origin: G::Origin,
    outcome: Unanswered<Infallible>,
  ) -> Self {
    let mut rest = Spent::default();
    rest.push(One(item));
    rest.push(One(origin));
    Self {
      claim: Some(claim),
      rest,
      outcome,
      counts: false,
    }
  }

  /// Settles the claim with its outcome, counted in `into`, under a catch, as
  /// [`Guarded::settle_for_mark`] does.
  pub(crate) fn settle(
    mut self,
    into: &Tally,
    caught: &mut Vec<Caught>,
  ) -> Option<Settled<G::Origin>> {
    let claim = self.claim.take()?;
    let outcome = mem::replace(&mut self.outcome, Unanswered::Dropped);
    let outcome = Outcome::Unanswered(outcome.cast());
    let (owed, after) = claim.settle_for_mark(outcome, into, self.counts, caught);
    Some((owed, after, mem::take(&mut self.rest)))
  }
}

impl<G: Claim> Drop for Unlent<G> {
  /// Never unwinds: the claim is settled with its outcome, and its origin let go, each under a
  /// catch, with nobody to tell; and then its rest goes, as its own drop does. The team has
  /// finished, and its stop's report was made: so the outcome is counted for nobody.
  fn drop(&mut self) {
    if let Some(claim) = self.claim.take() {
      let outcome = mem::replace(&mut self.outcome, Unanswered::Dropped);
      let mut caught = Vec::new();
      let outcome = Outcome::Unanswered(outcome.cast());
      claim.settle(outcome, &Tally::new(), &mut caught);
      for caught in caught {
        dispose(caught.into_payload());
      }
    }
  }
}

/// What waits among the team's late lends.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) enum Lend<G: Claim> {
  /// A claim, to be settled, and told.
  Claim(Unlent<G>),
  /// Values of a caller's that go: what a producer's act of a stream left.
  Spent(Spent),
}

/// The team's late lends: each claim that was handed to the team, unsettled, with its outcome; and
/// what a producer's thread leaves to go elsewhere. One lock around a queue that is open, or
/// closed; and, beside it, how many lends wait in it.
///
/// A member's receive can take a batch after its generation's claims were closed: it was out of
/// its cell when the reclaim closed the cell, and takes what was committed after. None of that
/// batch becomes a claim of the generation that was reclaimed, which may never come back: it waits
/// here, where the team settles it. So does what a stream's close drains from its queue: whoever
/// ran that close may hang in the first mark that it tells, and what waits here waits for nobody.
///
/// They are worked off one at a time, from the front, whoever handed them: by a round of the
/// flusher that holds its clone, by a member at a boundary, and by the supervisor's driver. Each
/// claim is settled, and its `settled` mark told, before the next one is taken from here. The
/// team's finish closes the queue, and what waits in it then is settled by whoever lets it go,
/// after the finish, with no mark. A lend that finds the queue closed comes after the finish, and
/// settles what it brought itself, with no mark. So no claim that the team settles before its
/// finish is left without its mark by this road.
#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
pub(crate) struct LateLends<G: Claim> {
  /// `None` once closed.
  list: Mutex<Option<VecDeque<Lend<G>>>>,
  /// How many lends wait in the queue: written under its lock, and read with none, so that a round
  /// takes that lock only where a lend waits. Every ordering of it is `SeqCst`.
  waiting: AtomicUsize,
}

#[allow(dead_code, reason = "used by member loops, flusher, and driver")]
impl<G: Claim> LateLends<G> {
  pub(crate) fn new() -> Self {
    Self {
      list: Mutex::new(Some(VecDeque::new())),
      waiting: AtomicUsize::new(0),
    }
  }

  /// Hands each of `claims`, which a member took, to the team, unsettled, with `outcome`: they wait
  /// here, and `claims` is left empty. Answers `false`, and leaves `claims` as they are, where the
  /// queue is closed: the team has finished. Whoever hands them calls the flusher's waker after it.
  pub(crate) fn hand(
    &self,
    claims: &mut Vec<Guarded<G>>,
    outcome: &Unanswered<Infallible>,
  ) -> bool {
    let mut list = lock(&self.list);
    let Some(waiting) = list.as_mut() else {
      return false;
    };
    // Claims and clones of the crate's own outcome move here: no code of a caller's runs.
    waiting.extend(claims.drain(..).map(|claim| {
      Lend::Claim(Unlent {
        claim: Some(claim),
        rest: Spent::default(),
        outcome: outcome.clone(),
        counts: true,
      })
    }));
    self.waiting.store(waiting.len(), Ordering::SeqCst);
    true
  }

  /// Hands each of `drained`, what a stream's close took out of its queue, to the team, and answers
  /// how many they were. A queue that is closed hands them back: the team has finished, and whoever
  /// drained them settles each, with no mark. Whoever hands them calls the flusher's waker after
  /// it.
  pub(crate) fn hand_drained(&self, drained: Vec<Unlent<G>>) -> Result<usize, Vec<Unlent<G>>> {
    let mut list = lock(&self.list);
    let Some(waiting) = list.as_mut() else {
      return Err(drained);
    };
    let handed = drained.len();
    waiting.extend(drained.into_iter().map(Lend::Claim));
    self.waiting.store(waiting.len(), Ordering::SeqCst);
    Ok(handed)
  }

  /// Leaves `spent` to the team, which lets it go on a thread of its own: a producer's thread, which
  /// may be inside another team's mark, drops nothing. A queue that is closed hands it back.
  /// Whoever leaves it calls the flusher's waker after it.
  pub(crate) fn spend(&self, spent: Spent) -> Result<(), Spent> {
    let mut list = lock(&self.list);
    let Some(waiting) = list.as_mut() else {
      return Err(spent);
    };
    waiting.push_back(Lend::Spent(spent));
    self.waiting.store(waiting.len(), Ordering::SeqCst);
    Ok(())
  }

  /// How many lends wait here: one load, and no lock.
  pub(crate) fn waiting(&self) -> usize {
    self.waiting.load(Ordering::SeqCst)
  }

  /// The lend at the front, whoever handed it, which leaves the queue: its taker settles it, and
  /// tells its mark, before it takes another. The queue keeps its room. Where none waits: one load,
  /// and no lock.
  pub(crate) fn next(&self) -> Option<Lend<G>> {
    if self.waiting() == 0 {
      return None;
    }
    let mut list = lock(&self.list);
    let waiting = list.as_mut()?;
    let next = waiting.pop_front();
    self.waiting.store(waiting.len(), Ordering::SeqCst);
    next
  }

  /// The room of the queue's buffer, for a law that reads that equal batches grow it no more.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn room(&self) -> usize {
    lock(&self.list).as_ref().map_or(0, VecDeque::capacity)
  }

  /// How many claims wait here: a lend that holds values alone counts for none.
  #[cfg(test)]
  pub(crate) fn claims_waiting(&self) -> usize {
    lock(&self.list).as_ref().map_or(0, |waiting| {
      waiting
        .iter()
        .filter(|lend| matches!(lend, Lend::Claim(_)))
        .count()
    })
  }

  /// The team's finish: closes the queue, and answers the lends that wait in it, unsettled.
  /// Whoever lets a claim go settles it with its outcome, with no mark. A queue that is closed
  /// already answers none.
  pub(crate) fn close(&self) -> Vec<Lend<G>> {
    let left = {
      let mut list = lock(&self.list);
      self.waiting.store(0, Ordering::SeqCst);
      list.take()
    };
    left.map(Vec::from).unwrap_or_default()
  }
}

impl<G: Claim> Default for LateLends<G> {
  fn default() -> Self {
    Self::new()
  }
}

impl<G: Claim> Drop for LateLends<G> {
  /// Never unwinds: each claim that still waits here is settled with its outcome, under a catch,
  /// with nobody to tell. Nobody shares the queue by now, so it is read with no lock.
  fn drop(&mut self) {
    let list = self
      .list
      .get_mut()
      .unwrap_or_else(std::sync::PoisonError::into_inner);
    drop(list.take());
  }
}

#[cfg(test)]
mod tests;
