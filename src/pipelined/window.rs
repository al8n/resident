//! One stream's pipelined window: the pure machine that is told what happened to the stream's
//! items between `prepare` and `advance`, and answers when the stream is listed for a free member,
//! when an item is taken or lent, when the front is ready to be advanced, and what an interruption
//! discards.
//!
//! It holds no lock, reads no clock, calls nothing of a caller's, and drops no value of a
//! caller's: the same inputs give the same actions.
//!
//! # Why the machine is shaped so
//!
//! - **A cell that waits is listed whatever the window's room, and whether or not the last item
//!   was taken.** It stands in the window already. Otherwise a full window whose front was lost in
//!   its first `prepare` would never be listed, and a stream whose last item was taken while an
//!   earlier one waited would never finish. Whether an item is prepared a second time, and never a
//!   third, is the member's ledger's decision: the window only hands a waiting item out as
//!   `Lent::Again`.
//! - **Whether the stream wants a member is checked once, as the last step of every input.** A
//!   take may be in flight while an item's first `prepare` is lost: nothing is listed then, since
//!   a take is in flight. When that take ends dry, the check at the end of `handle` sees the
//!   waiting cell and lists the stream, without waiting for another commit.
//! - **A dry take reads whether an item was offered since that take began.** A member's take can
//!   find the queue empty just before a producer commits and offers an item. Recording the offer
//!   on the take in flight keeps the dry end from marking the stream dry over that new item.
//! - **One take is in flight at a time.** Two concurrent takes of one queue could reach the window
//!   in the other order, swapping their items' places.
//! - **The front that is being advanced is left out of an interruption's discards.** It is in its
//!   owner's turn, which settles its claim; its later `Advanced` arrives on an interrupted window
//!   and changes nothing.
//! - **A `Taken` that arrives after an interruption is discarded as `Preparing`.** The member that
//!   took the item holds its claim, so the driver reclaims it through that member.

use core::{convert::Infallible, mem, num::NonZeroUsize};
use std::collections::VecDeque;

use crate::{Member, Unanswered};

/// What a window is told: a fact, in the past tense.
///
/// `T` is an item that waits to be prepared again, with its payload and its claim. `R` is one that
/// is prepared, with its prepared value, its payload and its claim. The window never looks into
/// either, and never drops one.
#[derive(Debug)]
pub(crate) enum Input<T, R> {
  /// The stream is first in its key's line.
  Promoted,
  /// An item was committed to the stream's queue.
  Offered,
  /// This member took the stream off the list of streams to prepare for.
  Claimed(Member),
  /// Its take brought the item at this ordinal of the stream's queue.
  Taken {
    /// The member whose take brought the item.
    by: Member,
    /// The item's ordinal in the stream.
    ordinal: u64,
    /// Whether this item is the stream's last.
    last: bool,
  },
  /// Its take found nothing.
  Dry(Member),
  /// The item was prepared.
  Prepared {
    /// The member that prepared the item.
    by: Member,
    /// The item's ordinal in the stream.
    ordinal: u64,
    /// What rests in the cell until the front is advanced.
    rest: R,
  },
  /// The item's `prepare` was lost by the body's own word, for the first time.
  Unprepared {
    /// The member whose `prepare` was lost.
    by: Member,
    /// The item's ordinal in the stream.
    ordinal: u64,
    /// What waits in the cell to be prepared again.
    rest: T,
  },
  /// The stream's owner is about to advance the front.
  Advancing(Member),
  /// The front's `advance` has ended, and its claim is settled.
  Advanced,
  /// The stream was given up, released or swept, and this is what its items read.
  Interrupted(Unanswered<Infallible>),
}

/// What a window answers: a verb, for its driver to do, in order.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Action<T, R> {
  /// Put the stream in the list of streams to prepare for.
  List,
  /// Take the stream's next item from its queue, for the member that claimed it, and tell the
  /// window what the take brought.
  Take,
  /// Hand this to the member that asked.
  Lend(Lent<T, R>),
  /// The front is prepared: put the stream before its owner, or before whoever is free.
  Ready,
  /// Settle this item by the window's cause, and let go what it brought.
  Discard(Discarded<T, R>),
}

/// What is handed to a member.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Lent<T, R> {
  /// The item it has just taken, to be prepared.
  Taken {
    /// The item's ordinal in the stream.
    ordinal: u64,
  },
  /// An item to be prepared a second time.
  Again {
    /// The item's ordinal in the stream.
    ordinal: u64,
    /// What waited in the cell to be prepared again.
    rest: T,
  },
  /// The front, to be advanced.
  Front {
    /// The item's ordinal in the stream.
    ordinal: u64,
    /// What rested in the front cell.
    rest: R,
  },
}

/// An item that leaves an interrupted window.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Discarded<T, R> {
  /// It waited to be prepared again.
  Waiting(T),
  /// It was prepared.
  Prepared(R),
  /// This member is preparing it, and has its claim.
  Preparing {
    /// The member that is preparing the item.
    by: Member,
    /// The item's ordinal in the stream.
    ordinal: u64,
  },
}

/// One stream's window: the items taken from its queue to be prepared and not yet advanced, in the
/// stream's order. Told what happened, it answers what its driver does, in order.
#[derive(Debug)]
pub(crate) struct Window<T, R> {
  /// How many cells it may hold.
  capacity: NonZeroUsize,
  /// Whether the stream is first in its key's line.
  open: bool,
  /// What interrupted the stream: the first cause stands.
  cause: Option<Unanswered<Infallible>>,
  /// The ordinal of the front: of the first cell, or, with no cell, of the item after the last
  /// one that left. Read only where a cell stands.
  front: u64,
  /// The cells, in the stream's order, with no gap.
  cells: VecDeque<Cell<T, R>>,
  /// Whether `List` was answered, and nobody has claimed the stream since.
  listed: bool,
  /// The take in flight.
  take: Option<Take>,
  /// Whether the queue was found empty, and no item was offered since that take began.
  dry: bool,
  /// Whether the stream's last item was taken.
  ended: bool,
}

/// A take in flight, and whether an item was offered since it began.
#[derive(Debug, Clone, Copy)]
struct Take {
  /// The member that claimed the stream for this take.
  by: Member,
  /// Whether an item was offered since this take began.
  offered: bool,
}

/// One item's place in a window.
#[derive(Debug)]
enum Cell<T, R> {
  /// This member is preparing the item.
  Preparing(Member),
  /// Its first `prepare` was lost by the body's own word, and it waits to be prepared again.
  Waiting(T),
  /// It is prepared, and rests until it reaches the front and is advanced.
  Prepared(R),
  /// It is the front, and the stream's owner is advancing it.
  Advancing,
}

impl<T, R> Window<T, R> {
  /// An empty window of `capacity` cells. `open`: its stream is first in its key's line already.
  pub(crate) const fn new(capacity: NonZeroUsize, open: bool) -> Self {
    Self {
      capacity,
      open,
      cause: None,
      front: 0,
      cells: VecDeque::new(),
      listed: false,
      take: None,
      dry: true,
      ended: false,
    }
  }

  /// Takes `input` in, and appends what it calls for to `actions`, in order. It clears nothing.
  pub(crate) fn handle(&mut self, input: Input<T, R>, actions: &mut Vec<Action<T, R>>) {
    if self.cause.is_some() {
      match input {
        Input::Taken { by, ordinal, .. } => {
          actions.push(Action::Discard(Discarded::Preparing { by, ordinal }));
        }
        Input::Prepared { rest, .. } => {
          actions.push(Action::Discard(Discarded::Prepared(rest)));
        }
        Input::Unprepared { rest, .. } => {
          actions.push(Action::Discard(Discarded::Waiting(rest)));
        }
        Input::Promoted
        | Input::Offered
        | Input::Claimed(_)
        | Input::Dry(_)
        | Input::Advanced
        | Input::Interrupted(_) => {}
        Input::Advancing(member) => {
          let _ = member;
        }
      }
    } else {
      match input {
        Input::Promoted => {
          self.open = true;
        }
        Input::Offered => {
          self.dry = false;
          if let Some(take) = &mut self.take {
            take.offered = true;
          }
        }
        Input::Claimed(by) => {
          debug_assert!(self.listed, "a stream is claimed only while it is listed");
          if self.listed {
            self.listed = false;
            if let Some((offset, cell)) = self
              .cells
              .iter_mut()
              .enumerate()
              .find(|(_, cell)| matches!(cell, Cell::Waiting(_)))
            {
              // An ordinal is below 2^63 in a team's life, so `front + offset` does not wrap.
              let ordinal = self.front + offset as u64;
              let Cell::Waiting(rest) = mem::replace(cell, Cell::Preparing(by)) else {
                unreachable!("the cell was just matched as `Waiting`");
              };
              actions.push(Action::Lend(Lent::Again { ordinal, rest }));
            } else {
              self.take = Some(Take { by, offered: false });
              actions.push(Action::Take);
            }
          }
        }
        Input::Taken { by, ordinal, last } => {
          let take_matches = self.take.is_some_and(|take| take.by == by);
          // An ordinal is below 2^63 in a team's life, so `front + len` does not wrap.
          let ordinal_matches =
            self.cells.is_empty() || ordinal == self.front + self.cells.len() as u64;
          debug_assert!(
            take_matches,
            "an item is taken only by the member whose take is in flight"
          );
          debug_assert!(
            ordinal_matches,
            "a taken item's ordinal follows the window's last cell with no gap"
          );
          if take_matches && ordinal_matches {
            self.take = None;
            if self.cells.is_empty() {
              self.front = ordinal;
            }
            self.cells.push_back(Cell::Preparing(by));
            if last {
              self.ended = true;
            }
            actions.push(Action::Lend(Lent::Taken { ordinal }));
          }
        }
        Input::Dry(by) => {
          let take = self.take.filter(|take| take.by == by);
          debug_assert!(
            take.is_some(),
            "a take ends dry only for the member whose take is in flight"
          );
          if let Some(take) = take {
            if !take.offered {
              self.dry = true;
            }
            self.take = None;
          }
        }
        Input::Prepared { by, ordinal, rest } => {
          let cell = self.preparing_cell(by, ordinal);
          debug_assert!(
            cell.is_some(),
            "an item is prepared only in a cell that this member is preparing"
          );
          if let Some(cell) = cell {
            *cell = Cell::Prepared(rest);
            if ordinal == self.front {
              actions.push(Action::Ready);
            }
          } else {
            actions.push(Action::Discard(Discarded::Prepared(rest)));
          }
        }
        Input::Unprepared { by, ordinal, rest } => {
          let cell = self.preparing_cell(by, ordinal);
          debug_assert!(
            cell.is_some(),
            "an item is left unprepared only in a cell that this member is preparing"
          );
          if let Some(cell) = cell {
            *cell = Cell::Waiting(rest);
          } else {
            actions.push(Action::Discard(Discarded::Waiting(rest)));
          }
        }
        Input::Advancing(_) => {
          let front_prepared = matches!(self.cells.front(), Some(Cell::Prepared(_)));
          debug_assert!(
            front_prepared,
            "the front is advanced only while it is prepared"
          );
          if front_prepared {
            let front = self
              .cells
              .front_mut()
              .expect("the front cell was just matched as `Prepared`");
            let Cell::Prepared(rest) = mem::replace(front, Cell::Advancing) else {
              unreachable!("the front cell was just matched as `Prepared`");
            };
            actions.push(Action::Lend(Lent::Front {
              ordinal: self.front,
              rest,
            }));
          }
        }
        Input::Advanced => {
          let front_advancing = matches!(self.cells.front(), Some(Cell::Advancing));
          debug_assert!(
            front_advancing,
            "the front finishes advancing only after its advance began"
          );
          if front_advancing {
            self.cells.pop_front();
            // An ordinal is below 2^63 in a team's life, so `front + 1` does not wrap.
            self.front += 1;
            if matches!(self.cells.front(), Some(Cell::Prepared(_))) {
              actions.push(Action::Ready);
            }
          }
        }
        Input::Interrupted(why) => {
          self.cause = Some(why);
          self.take = None;
          self.listed = false;
          let front = self.front;
          for (offset, cell) in self.cells.drain(..).enumerate() {
            // An ordinal is below 2^63 in a team's life, so `front + offset` does not wrap.
            let ordinal = front + offset as u64;
            match cell {
              Cell::Waiting(rest) => actions.push(Action::Discard(Discarded::Waiting(rest))),
              Cell::Prepared(rest) => actions.push(Action::Discard(Discarded::Prepared(rest))),
              Cell::Preparing(by) => {
                actions.push(Action::Discard(Discarded::Preparing { by, ordinal }));
              }
              Cell::Advancing => {}
            }
          }
        }
      }
    }
    if self.wants() {
      self.listed = true;
      actions.push(Action::List);
    }
  }

  /// Whether the front is prepared, and waits for its `advance`.
  pub(crate) fn is_ready(&self) -> bool {
    matches!(self.cells.front(), Some(Cell::Prepared(_)))
  }

  /// How many items are prepared, and wait for their `advance`.
  pub(crate) fn prepared(&self) -> usize {
    self
      .cells
      .iter()
      .filter(|cell| matches!(cell, Cell::Prepared(_)))
      .count()
  }

  /// Whether `List` was answered, and nobody has claimed the stream since.
  pub(crate) const fn is_listed(&self) -> bool {
    self.listed
  }

  /// Whether it holds an item, or a take is in flight.
  pub(crate) fn holds(&self) -> bool {
    !self.cells.is_empty() || self.take.is_some()
  }

  /// Whether an item waits to be prepared for the second time.
  pub(crate) fn waits(&self) -> bool {
    self
      .cells
      .iter()
      .any(|cell| matches!(cell, Cell::Waiting(_)))
  }

  /// Whether `member` has an item of the stream in its hands, to prepare it, or is on its way to
  /// one.
  pub(crate) fn is_with(&self, member: Member) -> bool {
    self.take.is_some_and(|take| take.by == member)
      || self
        .cells
        .iter()
        .any(|cell| matches!(cell, Cell::Preparing(by) if *by == member))
  }

  /// The ordinal of the front, where it is being advanced.
  pub(crate) fn advancing(&self) -> Option<u64> {
    matches!(self.cells.front(), Some(Cell::Advancing)).then_some(self.front)
  }

  /// Whether a member is wanted, to prepare an item of the stream.
  fn wants(&self) -> bool {
    let waiting = self
      .cells
      .iter()
      .any(|cell| matches!(cell, Cell::Waiting(_)));
    self.open
      && self.cause.is_none()
      && !self.listed
      && self.take.is_none()
      && (waiting || (self.cells.len() < self.capacity.get() && !self.ended && !self.dry))
  }

  /// The cell at `ordinal`, where it stands in the window and `by` is preparing it.
  fn preparing_cell(&mut self, by: Member, ordinal: u64) -> Option<&mut Cell<T, R>> {
    let offset = usize::try_from(ordinal.checked_sub(self.front)?).ok()?;
    self
      .cells
      .get_mut(offset)
      .filter(|cell| matches!(cell, Cell::Preparing(member) if *member == by))
  }
}

#[cfg(test)]
/// Snapshot of a window's internal state for test audits.
#[derive(Debug, Clone)]
pub(crate) struct WindowAudit {
  pub(crate) capacity: usize,
  pub(crate) interrupted: bool,
  pub(crate) take_by: Option<Member>,
  pub(crate) ended: bool,
  pub(crate) cells_len: usize,
  pub(crate) waiting: usize,
  pub(crate) prepared: usize,
  pub(crate) preparing_by: Vec<Member>,
}

#[cfg(test)]
impl<T, R> Window<T, R> {
  /// What interrupted the stream.
  pub(crate) const fn cause(&self) -> Option<&Unanswered<Infallible>> {
    self.cause.as_ref()
  }

  /// Whether its stream is first in its key's line; how many cells it has; whether a take is in
  /// flight; and whether the stream's last item was taken.
  pub(crate) fn words(&self) -> (bool, usize, bool, bool) {
    (self.open, self.cells.len(), self.take.is_some(), self.ended)
  }

  /// Full read-only snapshot of the window's cells and take for simulator audits.
  pub(crate) fn audit_view(&self) -> WindowAudit {
    let mut waiting = 0;
    let mut prepared = 0;
    let mut preparing_by = Vec::new();
    for cell in &self.cells {
      match cell {
        Cell::Waiting(_) => waiting += 1,
        Cell::Prepared(_) => prepared += 1,
        Cell::Preparing(by) => preparing_by.push(*by),
        Cell::Advancing => {}
      }
    }
    WindowAudit {
      capacity: self.capacity.get(),
      interrupted: self.cause.is_some(),
      take_by: self.take.map(|take| take.by),
      ended: self.ended,
      cells_len: self.cells.len(),
      waiting,
      prepared,
      preparing_by,
    }
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
