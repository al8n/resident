#![allow(dead_code, reason = "driven from team drivers, flusher, and members")]
//! Who finishes what an act of a keyed or pipelined team's table leaves; and the one teller of the
//! marks that are owed to the node below.
//!
//! An act of the table answers an [`After`]: the streams' fates that it completed, which are told;
//! the claims that it handed to the team's late lends, which are worked off; and what goes last.
//! Whoever ran the act finishes it, in that order, through its own [`Acts`]: a member at a
//! boundary, the supervisor's driver, a round of the flusher, a producer's thread, and the drop of
//! the supervisor's frame each tell, help and spend in their own way.

use core::{mem, panic::AssertUnwindSafe, task::Waker};
use std::panic::catch_unwind;

use crate::{
  CallbackKind, Claim, Downstream, Member, Parent,
  cell::{LateMarks, Left, Owed},
  claim::{LateLends, Lend, let_go, wake_caught},
  driver::Record,
  entry::{After, Ending, Spent},
  member::Caught,
  team::Tally,
};

/// How a runner finishes what an act of the table left.
pub(crate) trait Acts<G: Claim> {
  /// Tells `owed`, or leaves it where the team tells it.
  fn tell(&mut self, owed: Owed<G::Origin>);

  /// `handed` claims were handed to the team's late lends: the runner works off as many, or leaves
  /// them to the flusher, which was woken.
  fn help(&mut self, handed: usize);

  /// `spent` goes last.
  fn spend(&mut self, spent: Spent);

  /// Where what a caller's code panicked with goes.
  fn caught(&mut self) -> &mut Vec<Caught>;

  /// Whether the runner may go on: asked before each lend that it works off. A member asks its
  /// heartbeat, and a fence that landed there ends it.
  fn goes_on(&mut self) -> bool {
    true
  }
}

impl<O> After<O> {
  /// Finishes the act: each fate is told; then the claims that were handed are worked off; then
  /// the rest goes.
  pub(crate) fn finish<G: Claim<Origin = O>>(mut self, acts: &mut dyn Acts<G>) {
    for ending in mem::take(&mut self.endings) {
      acts.tell(Owed::Ended(ending));
    }
    if self.handed > 0 {
      acts.help(self.handed);
    }
    let spent = mem::take(&mut self.spent);
    if !spent.is_empty() {
      acts.spend(spent);
    }
  }

  /// What `other` leaves is left too, after what is left already.
  pub(crate) fn join(&mut self, mut other: Self) {
    self.endings.append(&mut other.endings);
    self.handed += other.handed;
    self.spent.join(mem::take(&mut other.spent));
  }

  /// The team has finished: each fate stays untold, and what is left goes, each under a catch of
  /// its own. What a drop panicked with goes into `caught`.
  pub(crate) fn let_go(mut self, caught: &mut Vec<Caught>) {
    for Ending { origin, .. } in mem::take(&mut self.endings) {
      let_go(origin, CallbackKind::Drop, caught);
    }
    mem::take(&mut self.spent).let_go(caught);
  }
}

/// How a thread that is none of the team's finishes an act of the table: a producer's, which may be
/// inside another team's mark; and a member that lets go. It tells, settles and drops nothing
/// itself: the flusher does, and is woken for it. Where the team has finished, what it would leave
/// goes here, each under a catch, and no mark is told.
pub(crate) struct OnCaller<'a, G: Claim> {
  pub(crate) late: &'a LateMarks<G::Origin>,
  pub(crate) lends: &'a LateLends<G>,
  pub(crate) flusher: &'a Waker,
  pub(crate) caught: &'a mut Vec<Caught>,
}

impl<G: Claim> Acts<G> for OnCaller<'_, G> {
  fn tell(&mut self, owed: Owed<G::Origin>) {
    match self.late.push(owed) {
      Ok(()) => wake_caught(self.flusher, self.caught),
      Err(owed) => owed.let_go(self.caught),
    }
  }

  /// Nothing: the flusher was woken as the claims were handed, and works them off.
  fn help(&mut self, _handed: usize) {}

  fn spend(&mut self, spent: Spent) {
    match self.lends.spend(spent) {
      Ok(()) => wake_caught(self.flusher, self.caught),
      Err(spent) => spent.let_go(self.caught),
    }
  }

  fn caught(&mut self) -> &mut Vec<Caught> {
    self.caught
  }
}

/// Works off `handed` claims of the team's late `lends`, from the front, whoever handed them: each
/// is settled, counted in `into`, told, and finished before the next is taken, so that between two
/// of them nothing of the team's is in this frame. A lend that holds values alone, met on the way,
/// is spent, and counts for none.
///
/// Why from the team's queue, and not from a list of the runner's own: a runner can hang inside a
/// mark, in the node below; what it held would then be settled by nobody. What waits in the queue
/// is worked off by the flusher, which was woken as it was handed.
///
/// How many lends wait is read once: callers that go on handing keep nobody here.
pub(crate) fn work_off<G: Claim>(
  acts: &mut dyn Acts<G>,
  lends: &LateLends<G>,
  into: &Tally,
  mut handed: usize,
) {
  for _ in 0..lends.waiting() {
    if handed == 0 || !acts.goes_on() {
      return;
    }
    match lends.next() {
      Some(Lend::Claim(unlent)) => {
        handed -= 1;
        if let Some((owed, after, rest)) = unlent.settle(into, acts.caught()) {
          acts.tell(owed);
          after.finish(acts);
          if !rest.is_empty() {
            acts.spend(rest);
          }
        }
      }
      Some(Lend::Spent(spent)) => acts.spend(spent),
      None => return,
    }
  }
}

/// Tells `owed` on `clone`: the one teller of an item's `settled`, and of a stream's `ended`, for a
/// member, the driver and the flusher alike.
///
/// An item's `settled` is told; then its stream, where it has one, hears that it was; and where
/// that completed the stream's fate, `is_open` is asked, as before every call of the downstream:
/// where it answers yes, the stream's `ended` is told too, on the same clone, before the clone goes
/// back. Where it answers no, the clone's cell was closed inside the item's mark, and that clone
/// is called no more: the fate is answered, for the caller to owe, or to leave untold.
///
/// Each mark is told under a catch: one that panics goes into `caught`, as a `Mark`, and moves the
/// team's count of the downstream's panics in `record`. What is left goes last: it is answered,
/// and no caller's value is dropped here. `by`: the member in whose turn the mark is told.
pub(crate) fn tell<Origin, O, D: Downstream<Origin, O>>(
  clone: &mut D,
  owed: Owed<Origin>,
  by: Option<Member>,
  record: &Record,
  is_open: impl Fn() -> bool,
  caught: &mut Vec<Caught>,
) -> (Option<Ending<Origin>>, Left<Origin>) {
  let (origin, at, fate, counts, stream) = match owed {
    Owed::Settled {
      origin,
      at,
      fate,
      counts,
      stream,
    } => (origin, at, fate, counts, stream),
    Owed::Ended(ending) => {
      let origin = tell_ended(clone, ending, by, record, caught);
      let left = Left {
        origins: [Some(origin), None],
        stream: None,
      };
      return (None, left);
    }
  };
  told(
    || clone.settled(Parent::filed(&origin, at, by), fate),
    record,
    caught,
  );
  let Some(stream) = stream else {
    let left = Left {
      origins: [Some(origin), None],
      stream: None,
    };
    return (None, left);
  };
  let (goes, ending) = stream.told(origin, at, counts);
  let (untold, named) = match ending {
    None => (None, None),
    Some(ending) if is_open() => (None, Some(tell_ended(clone, ending, by, record, caught))),
    Some(ending) => (Some(ending), None),
  };
  let left = Left {
    origins: [goes, named],
    stream: Some(stream),
  };
  (untold, left)
}

/// Tells the `ended` of the stream whose fate `ending` is, on `clone`, and answers the origin that
/// named it.
fn tell_ended<Origin, O, D: Downstream<Origin, O>>(
  clone: &mut D,
  ending: Ending<Origin>,
  by: Option<Member>,
  record: &Record,
  caught: &mut Vec<Caught>,
) -> Origin {
  let Ending { origin, at, fate } = ending;
  told(
    || clone.ended(Parent::filed(&origin, at, by), fate),
    record,
    caught,
  );
  origin
}

/// Makes `mark`, one mark's call of the downstream, under a catch.
fn told(mark: impl FnOnce(), record: &Record, caught: &mut Vec<Caught>) {
  // The closure holds the clone, which its holder puts back whatever the mark did, and reads the
  // origin: neither is left half written by an unwind.
  if let Err(payload) = catch_unwind(AssertUnwindSafe(mark)) {
    record.faulted();
    caught.push(Caught::new(CallbackKind::Mark, payload));
  }
}
