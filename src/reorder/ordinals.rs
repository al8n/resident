//! One lane's order, as a pure machine.
//!
//! - The window counts from the oldest open ordinal, itself included: a window of 1 lets the
//!   oldest one alone send while another member has it.
//! - Nobody waits on an ordinal that is only queued: an item that is asked again waits for whoever
//!   is free, and that may be the very member that would wait.
//! - Nobody waits on itself: a member's batch may be larger than the window.
//! - An item that sends nothing never waits, and its mark waits here behind the oldest open one,
//!   so the window bounds outputs and not marks.
//! - A tail leaves after its parent's mark and before any later ordinal's outputs where it is
//!   there in time; an output that the inner downstream has already been asked for leaves first,
//!   since the next call goes on from there with the same parent.

use core::num::NonZeroUsize;
use std::collections::{BTreeMap, VecDeque, btree_map};

use crate::{Fate, Member, OutcomeKind};

/// One lane's order: buffers outputs and settled marks from the lowest ordinal not yet passed on,
/// and lets each leave in its lane's order without dropping, cloning or comparing an origin or an
/// output.
#[derive(Debug)]
pub(crate) struct Ordinals<Origin, O> {
  /// How far past the oldest open ordinal a member may send while another member has that one.
  window: NonZeroUsize,
  /// The lowest ordinal that was not passed on.
  next: u64,
  /// The lowest ordinal that is not settled: never below `next`.
  open: u64,
  /// What is known of each ordinal from `next` on. An ordinal that nobody named has no entry.
  items: BTreeMap<u64, Item<Origin, O>>,
  /// Who has an ordinal in hand that has no entry, since its origin could not be cloned: the
  /// window counts from it all the same.
  held: BTreeMap<u64, Member>,
  /// Outputs that a member's end made after its last item, under that item's ordinal.
  tails: BTreeMap<u64, Tail<Origin, O>>,
  /// The output that came back unsent: its ordinal, and whether it is a tail's. The inner's wait
  /// was made for its parent, so it leaves first.
  again: Option<(u64, bool)>,
  /// A step that `leave` took out was not `returned` yet.
  out: bool,
  /// The inner downstream took its queue away.
  closed: bool,
}

#[derive(Debug)]
struct Item<Origin, O> {
  /// `None`: it is out with the step that is being passed on; or the entry was made by a `settle`
  /// whose origin could not be cloned, and it holds no output.
  origin: Option<Origin>,
  /// The member that has it in hand; `None`: nobody has, or nobody that was named.
  holder: Option<Member>,
  outputs: VecDeque<O>,
  /// Set once: what became of it.
  end: Option<Fate>,
  /// An output of it did not go below as it was sent here.
  spoiled: bool,
}

#[derive(Debug)]
struct Tail<Origin, O> {
  origin: Option<Origin>,
  outputs: VecDeque<O>,
}

/// What may leave now, taken out: whose it is, and what it is.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Leaving<Origin> {
  pub(crate) ordinal: u64,
  pub(crate) origin: Origin,
  pub(crate) tail: bool,
}

/// One step that leaves a lane: an output, or an item's settled mark.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step<O> {
  Output(O),
  Settled(Fate),
}

/// How the step that was out ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Returned<O> {
  /// It was not sent, and goes back to the front.
  Unsent(O),
  /// It went below, or the mark was told.
  Done,
  /// A `send` that unwound took it.
  Lost,
}

/// Whether an ordinal may send an output into the lane now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gate {
  Open,
  Wait,
  Closed,
}

/// What a closed or emptied lane hands out for its caller to let go.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Spent<Origin, O> {
  Origin(Origin),
  Output(O),
}

/// Takes the front output and its origin out together, leaving both untouched where either is
/// absent.
fn take_output<Origin, O>(
  origin: &mut Option<Origin>,
  outputs: &mut VecDeque<O>,
) -> Option<(Origin, O)> {
  if origin.is_none() || outputs.is_empty() {
    return None;
  }
  let output = outputs.pop_front()?;
  let Some(taken) = origin.take() else {
    outputs.push_front(output);
    return None;
  };
  Some((taken, output))
}

impl<Origin, O> Ordinals<Origin, O> {
  /// A fresh lane's order, counting from ordinal 0, with `window`.
  pub(crate) const fn new(window: NonZeroUsize) -> Self {
    Self {
      window,
      next: 0,
      open: 0,
      items: BTreeMap::new(),
      held: BTreeMap::new(),
      tails: BTreeMap::new(),
      again: None,
      out: false,
      closed: false,
    }
  }

  /// Whether an entry at `ordinal` still needs an origin cloned for it.
  pub(crate) fn wants_origin(&self, ordinal: u64, tail: bool) -> bool {
    if tail {
      !self.tails.contains_key(&ordinal)
    } else {
      ordinal >= self.next && !self.items.contains_key(&ordinal)
    }
  }

  /// Records who holds `ordinal` in hand, making its entry when `origin` came and none stood;
  /// hands back the origin it did not use. Where no entry stands and no origin came, it keeps the
  /// holder alone.
  pub(crate) fn hold(
    &mut self,
    ordinal: u64,
    holder: Option<Member>,
    origin: Option<Origin>,
  ) -> Option<Origin> {
    if ordinal < self.next {
      return origin;
    }
    if let Some(item) = self.items.get_mut(&ordinal) {
      if item.end.is_none() {
        item.holder = holder;
      }
      return origin;
    }
    self.held.remove(&ordinal);
    let Some(origin) = origin else {
      if let Some(holder) = holder {
        self.held.insert(ordinal, holder);
      }
      return None;
    };
    self.items.insert(
      ordinal,
      Item {
        origin: Some(origin),
        holder,
        outputs: VecDeque::new(),
        end: None,
        spoiled: false,
      },
    );
    None
  }

  /// Whether `me` may send an output for `ordinal` now, must wait on another member's oldest open
  /// item, or finds the place closed.
  pub(crate) fn gate(&self, ordinal: u64, me: Option<Member>, tail: bool) -> Gate {
    if self.closed {
      return Gate::Closed;
    }
    if !tail
      && (ordinal < self.next
        || self
          .items
          .get(&ordinal)
          .is_some_and(|item| item.end.is_some()))
    {
      return Gate::Closed;
    }
    if ordinal.saturating_sub(self.open) < u64::try_from(self.window.get()).unwrap_or(u64::MAX) {
      return Gate::Open;
    }
    let holder = match self.items.get(&self.open) {
      Some(item) => item.holder,
      None => self.held.get(&self.open).copied(),
    };
    if let Some(holder) = holder
      && me != Some(holder)
    {
      return Gate::Wait;
    }
    Gate::Open
  }

  /// Queues `output` at the back of `ordinal`'s item or tail; hands back the output where it was
  /// not taken, and the origin it did not use.
  pub(crate) fn output(
    &mut self,
    ordinal: u64,
    tail: bool,
    output: O,
    origin: Option<Origin>,
  ) -> (Result<(), O>, Option<Origin>) {
    if self.gate(ordinal, None, tail) == Gate::Closed {
      return (Err(output), origin);
    }
    if tail {
      if let Some(entry) = self.tails.get_mut(&ordinal) {
        entry.outputs.push_back(output);
        return (Ok(()), origin);
      }
      let Some(origin) = origin else {
        return (Err(output), None);
      };
      let mut outputs = VecDeque::new();
      outputs.push_back(output);
      self.tails.insert(
        ordinal,
        Tail {
          origin: Some(origin),
          outputs,
        },
      );
      (Ok(()), None)
    } else if let Some(item) = self.items.get_mut(&ordinal) {
      item.outputs.push_back(output);
      (Ok(()), origin)
    } else {
      (Err(output), origin)
    }
  }

  /// Settles `ordinal` with `fate` where no end stands yet, clears its holder, and advances `open`
  /// past settled entries; hands back the origin it did not use.
  pub(crate) fn settle(
    &mut self,
    ordinal: u64,
    fate: Fate,
    origin: Option<Origin>,
  ) -> Option<Origin> {
    if ordinal < self.next {
      return origin;
    }
    let unused = if let Some(item) = self.items.get_mut(&ordinal) {
      if item.end.is_some() {
        return origin;
      }
      item.end = Some(fate);
      item.holder = None;
      origin
    } else {
      self.held.remove(&ordinal);
      self.items.insert(
        ordinal,
        Item {
          origin,
          holder: None,
          outputs: VecDeque::new(),
          end: Some(fate),
          spoiled: false,
        },
      );
      None
    };
    while self
      .items
      .get(&self.open)
      .is_some_and(|item| item.end.is_some())
    {
      self.open += 1;
    }
    unused
  }

  /// Whether `leave` would take anything out of an entry.
  pub(crate) fn may_leave(&self) -> bool {
    self
      .tails
      .first_key_value()
      .is_some_and(|(&ordinal, _)| ordinal < self.next)
      || self
        .items
        .get(&self.next)
        .is_some_and(|item| !item.outputs.is_empty() || item.end.is_some())
  }

  /// Takes out the next step that may leave in order, if any.
  pub(crate) fn leave(&mut self) -> Option<(Leaving<Origin>, Step<O>)> {
    debug_assert!(!self.out, "a step is still out");
    if let Some((ordinal, tail)) = self.again.take() {
      let step = if tail {
        self
          .tails
          .get_mut(&ordinal)
          .and_then(|entry| take_output(&mut entry.origin, &mut entry.outputs))
      } else {
        self
          .items
          .get_mut(&ordinal)
          .and_then(|entry| take_output(&mut entry.origin, &mut entry.outputs))
      };
      if let Some((origin, output)) = step {
        self.out = true;
        return Some((
          Leaving {
            ordinal,
            origin,
            tail,
          },
          Step::Output(output),
        ));
      }
    }
    loop {
      if let Some(mut first) = self.tails.first_entry()
        && *first.key() < self.next
      {
        let ordinal = *first.key();
        let entry = first.get_mut();
        if let Some((origin, output)) = take_output(&mut entry.origin, &mut entry.outputs) {
          self.out = true;
          return Some((
            Leaving {
              ordinal,
              origin,
              tail: true,
            },
            Step::Output(output),
          ));
        }
      }
      let next = self.next;
      if let Some(item) = self.items.get_mut(&next)
        && let Some((origin, output)) = take_output(&mut item.origin, &mut item.outputs)
      {
        self.out = true;
        return Some((
          Leaving {
            ordinal: next,
            origin,
            tail: false,
          },
          Step::Output(output),
        ));
      }
      let Some(end) = self
        .items
        .get(&next)
        .filter(|item| item.outputs.is_empty())
        .and_then(|item| item.end)
      else {
        return None;
      };
      self.next += 1;
      let Some(mut item) = self.items.remove(&next) else {
        return None;
      };
      let Some(origin) = item.origin.take() else {
        continue;
      };
      let fate = match end {
        Fate::Whole if item.spoiled => Fate::GivenUp(OutcomeKind::Displaced),
        other => other,
      };
      self.out = true;
      return Some((
        Leaving {
          ordinal: next,
          origin,
          tail: false,
        },
        Step::Settled(fate),
      ));
    }
  }

  /// Finishes the step that `leave` took out; hands back the origin of a settled mark or of an
  /// emptied tail.
  pub(crate) fn returned(&mut self, leaving: Leaving<Origin>, how: Returned<O>) -> Option<Origin> {
    debug_assert!(self.out, "no step was out");
    self.out = false;
    match how {
      Returned::Unsent(output) => {
        self.again = Some((leaving.ordinal, leaving.tail));
        if leaving.tail {
          if let Some(tail) = self.tails.get_mut(&leaving.ordinal) {
            tail.outputs.push_front(output);
            tail.origin.replace(leaving.origin)
          } else {
            let mut outputs = VecDeque::new();
            outputs.push_front(output);
            self.tails.insert(
              leaving.ordinal,
              Tail {
                origin: Some(leaving.origin),
                outputs,
              },
            );
            None
          }
        } else if let Some(item) = self.items.get_mut(&leaving.ordinal) {
          item.outputs.push_front(output);
          item.origin.replace(leaving.origin)
        } else {
          let mut outputs = VecDeque::new();
          outputs.push_front(output);
          self.items.insert(
            leaving.ordinal,
            Item {
              origin: Some(leaving.origin),
              holder: None,
              outputs,
              end: None,
              spoiled: false,
            },
          );
          None
        }
      }
      Returned::Done | Returned::Lost => {
        let lost = matches!(how, Returned::Lost);
        if leaving.tail {
          if let btree_map::Entry::Occupied(mut tail) = self.tails.entry(leaving.ordinal) {
            if tail.get().outputs.is_empty() {
              tail.remove();
              Some(leaving.origin)
            } else {
              tail.get_mut().origin.replace(leaving.origin)
            }
          } else {
            Some(leaving.origin)
          }
        } else if let Some(item) = self.items.get_mut(&leaving.ordinal) {
          if lost {
            item.spoiled = true;
          }
          item.origin.replace(leaving.origin)
        } else {
          Some(leaving.origin)
        }
      }
    }
  }

  /// Marks the lane closed, drains every buffered output and tail into `spent`, and spoils each
  /// item that held an output, keeping the items for their marks.
  pub(crate) fn close(&mut self, spent: &mut Vec<Spent<Origin, O>>) {
    self.closed = true;
    self.again = None;
    for item in self.items.values_mut() {
      if !item.outputs.is_empty() {
        item.spoiled = true;
        spent.extend(item.outputs.drain(..).map(Spent::Output));
      }
    }
    while let Some((_, mut tail)) = self.tails.pop_first() {
      spent.extend(tail.outputs.drain(..).map(Spent::Output));
      if let Some(origin) = tail.origin.take() {
        spent.push(Spent::Origin(origin));
      }
    }
  }

  /// Closes the lane and drains every remaining entry into `spent`.
  pub(crate) fn empty(&mut self, spent: &mut Vec<Spent<Origin, O>>) {
    self.close(spent);
    while let Some((_, mut item)) = self.items.pop_first() {
      spent.extend(item.outputs.drain(..).map(Spent::Output));
      if let Some(origin) = item.origin.take() {
        spent.push(Spent::Origin(origin));
      }
    }
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
