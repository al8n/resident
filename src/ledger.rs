#![allow(dead_code, reason = "turn claim ledger driven by member loops")]
//! A member's ledger: what each claim of a turn reads, and what the suspects of one lost turn
//! share.

use core::mem;

use packvec::Utf8Bytes;

use crate::{
  Fault, LossKind, Member, OutcomeKind,
  driver::Fact,
  sync::{AtomicBool, Ordering},
};

/// The kind of a turn: which of the body's calls it is, and whose item it works.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TurnKind {
  /// A pooled team's batch, fresh from its queue.
  Fresh,
  /// One suspect of a lost batch, asked again alone.
  Suspect,
  /// One item of a keyed team's stream.
  Stream,
  /// A pipelined team's `prepare` of one item.
  Prepare,
  /// A pipelined team's `advance` of one item.
  Advance,
}

impl TurnKind {
  /// The stage the turn calls: `Prepare` and `Advance` are their own; the other three are `Work`.
  pub(crate) const fn stage(self) -> Stage {
    match self {
      Self::Fresh | Self::Suspect | Self::Stream => Stage::Work,
      Self::Prepare => Stage::Prepare,
      Self::Advance => Stage::Advance,
    }
  }

  /// Whether the turn works an item of a stream, a keyed team's or a pipelined team's: a refusal
  /// of it interrupts the stream.
  pub(crate) const fn in_a_stream(self) -> bool {
    matches!(self, Self::Stream | Self::Prepare | Self::Advance)
  }
}

/// A stage of the body: what a loss is counted on, and what a recovery names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Stage {
  /// `work`: a pooled team's, a suspect's, or a keyed team's.
  Work,
  /// A pipelined team's `prepare`.
  Prepare,
  /// A pipelined team's `advance`.
  Advance,
}

impl Stage {
  /// The stage's place among the three.
  pub(crate) const fn slot(self) -> usize {
    match self {
      Self::Work => 0,
      Self::Prepare => 1,
      Self::Advance => 2,
    }
  }
}

/// What a ledger is told: a fact, in the past tense.
#[derive(Debug)]
pub(crate) enum Input {
  /// A receive brought these entries, and a turn begins. For each entry, in the order it was
  /// received: `None`, nothing stands against it; `Some(Withdrawn)` or `Some(Quarantined)`, it is
  /// refused. `second`: this `prepare` is its item's second.
  Began {
    kind: TurnKind,
    second: bool,
    entries: Vec<Option<OutcomeKind>>,
  },
  /// The body sent an output for the entry at this position.
  Emitted(usize),
  /// The body answered the entry at this position.
  Answered(usize),
  /// The team gave the entry at this position up while it was lent: its claim reads the team's
  /// outcome, and an answer of the body's for it was handed back. It is no longer left, and is
  /// never asked again.
  GivenUp(usize),
  /// The call returned, with the body's own words.
  CallReturned(Result<(), Fault<()>>),
  /// The call panicked.
  Panicked,
}

/// What a ledger answers: a verb, for its driver to do, in order.
///
/// A position in `Refuse` is an entry's place in the batch, as it was received. From `Lend` on, a
/// position is a place among the entries that were lent, in their order, from 0: the index a body
/// passes to a door, and the index into the turn's items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Action {
  /// Settle the claim at this position so, with no call into the body.
  Refuse(usize, OutcomeKind),
  /// Keyed and pipelined: the stream is interrupted, since its item was refused so.
  Interrupt(OutcomeKind),
  /// Lend what is left to the body. Whoever runs it compacts the claims.
  Lend,
  /// Take the claim at this position, if it is still there, and settle it so.
  Settle(usize, OutcomeKind),
  /// Pooled: ask the item at this position again, alone. Pipelined: prepare it again.
  Isolate(usize),
  /// Quarantine the fingerprint of the item at this position, as the `Settle` that follows blames
  /// it: where that settle finds the claim gone, nothing is quarantined.
  Quarantine(usize),
  /// Pipelined: what `prepare` made rests in its window, with the claim.
  Rest,
  /// Drop the state.
  DropState,
  /// Set the lost batch's bit, and write into the fact whether it was clear, as the `Settle` before
  /// it blamed the item: where that settle found the claim gone, nothing is explained.
  Explain,
  /// Tell the supervisor this fact.
  Report(Fact),
  /// End the member.
  Exit,
}

/// One built state's ledger. Told what happened in a turn, it answers what its driver does, in
/// order. It holds no claim, calls nothing and reads no clock: the same inputs give the same
/// actions.
#[derive(Debug)]
pub(crate) struct Ledger {
  member: Member,
  /// Whether each stage has returned `Ok` since the build, at its slot.
  returned_ok: [bool; 3],
  /// The turn in flight, from its `Lend` to the end of its call.
  turn: Option<InFlight>,
  /// Whether it answered `Exit`: it is told nothing more.
  exited: bool,
}

/// A turn in flight.
#[derive(Debug)]
struct InFlight {
  kind: TurnKind,
  /// Whether this `prepare` is its item's second.
  second: bool,
  /// The entries that were lent, at their positions.
  lent: Vec<Lent>,
}

/// What the body did with one entry that was lent, and whether the team gave it up meanwhile.
#[derive(Debug, Clone, Copy, Default)]
struct Lent {
  emitted: bool,
  answered: bool,
  given_up: bool,
}

impl Lent {
  /// Whether the entry is still the turn's to deal with: neither answered nor given up.
  const fn is_left(self) -> bool {
    !self.answered && !self.given_up
  }
}

impl Ledger {
  /// The ledger of `member`'s state, as it was built.
  pub(crate) const fn new(member: Member) -> Self {
    Self {
      member,
      returned_ok: [false; 3],
      turn: None,
      exited: false,
    }
  }

  /// Whether the body answered the entry at `at` in the turn in flight.
  pub(crate) fn is_answered(&self, at: usize) -> bool {
    self
      .turn
      .as_ref()
      .and_then(|turn| turn.lent.get(at))
      .is_some_and(|lent| lent.answered)
  }

  /// The stage of the turn in flight, where one is in flight.
  pub(crate) fn stage(&self) -> Option<Stage> {
    self.turn.as_ref().map(|turn| turn.kind.stage())
  }

  /// Takes `input` in, and appends what it calls for to `actions`, in order. It clears nothing. An
  /// input out of order is a defect of whoever feeds it: it appends nothing.
  pub(crate) fn handle(&mut self, input: Input, actions: &mut Vec<Action>) {
    debug_assert!(!self.exited, "a ledger is told nothing after `Exit`");
    if self.exited {
      return;
    }
    match input {
      Input::Began {
        kind,
        second,
        entries,
      } => self.began(kind, second, entries, actions),
      Input::Emitted(at) => self.record(at, |lent| lent.emitted = true),
      Input::Answered(at) => self.record(at, |lent| lent.answered = true),
      Input::GivenUp(at) => self.record(at, |lent| lent.given_up = true),
      Input::CallReturned(Ok(())) => self.returned(true, actions),
      Input::CallReturned(Err(Fault::Recoverable(()))) => self.returned(false, actions),
      Input::CallReturned(Err(Fault::Fatal(()))) => self.lost(LossKind::Declared, actions),
      Input::Panicked => self.lost(LossKind::Panicked, actions),
    }
  }

  /// A turn begins: each refused entry is settled with no call, and what is left is lent.
  fn began(
    &mut self,
    kind: TurnKind,
    second: bool,
    entries: Vec<Option<OutcomeKind>>,
    actions: &mut Vec<Action>,
  ) {
    debug_assert!(
      self.turn.is_none(),
      "a turn begins once the one before it has ended"
    );
    if self.turn.is_some() {
      return;
    }
    debug_assert!(
      !entries.is_empty() && (kind == TurnKind::Fresh || entries.len() == 1),
      "a turn works one item, or a fresh batch of them"
    );
    let mut lent = Vec::with_capacity(entries.len());
    let refused = entries.iter().filter(|against| against.is_some()).count();
    let per_refused = if kind.in_a_stream() { 2 } else { 1 };
    let extra = if refused < entries.len() { 1 } else { 0 };
    actions.reserve(refused.saturating_mul(per_refused).saturating_add(extra));
    for (at, against) in entries.into_iter().enumerate() {
      match against {
        None => lent.push(Lent::default()),
        Some(why) => {
          debug_assert!(
            matches!(why, OutcomeKind::Withdrawn | OutcomeKind::Quarantined),
            "an entry is refused as withdrawn, or as quarantined"
          );
          actions.push(Action::Refuse(at, why));
          if kind.in_a_stream() {
            actions.push(Action::Interrupt(why));
          }
        }
      }
    }
    if !lent.is_empty() {
      actions.push(Action::Lend);
      self.turn = Some(InFlight { kind, second, lent });
    }
  }

  /// The body emitted for the entry at `at`, or answered it, or the team gave it up: the ledger
  /// marks it, and calls for nothing. A `prepare` is handed no door, and is told of no entry; an
  /// entry that was answered, or given up, is told of nothing more.
  fn record(&mut self, at: usize, mark: impl FnOnce(&mut Lent)) {
    let entry = self
      .turn
      .as_mut()
      .filter(|turn| turn.kind != TurnKind::Prepare)
      .and_then(|turn| turn.lent.get_mut(at))
      .filter(|entry| entry.is_left());
    debug_assert!(
      entry.is_some(),
      "a door names an entry that was lent to the turn in flight, and is still left"
    );
    if let Some(entry) = entry {
      mark(entry);
    }
  }

  /// The call returned `Ok`, or `Recoverable`, and the state stands. What a `prepare` made rests;
  /// what any other turn left reads `Forgotten`, or `Faulted`. A stage's first `Ok` since the build
  /// is reported, where the build followed a loss.
  fn returned(&mut self, ok: bool, actions: &mut Vec<Action>) {
    let Some(turn) = self.end() else {
      return;
    };
    if turn.kind == TurnKind::Prepare {
      actions.push(Action::Rest);
    } else {
      let read = if ok {
        OutcomeKind::Forgotten
      } else {
        OutcomeKind::Faulted
      };
      let left = turn.lent.iter().filter(|lent| lent.is_left()).count();
      actions.reserve(left);
      for (at, lent) in turn.lent.iter().enumerate() {
        if lent.is_left() {
          actions.push(Action::Settle(at, read));
        }
      }
    }
    if ok && let Some(fact) = self.recovered(turn.kind) {
      actions.push(Action::Report(fact));
    }
  }

  /// The state is lost, by a panic or by the body's own word. The claims left are dealt with
  /// first; then the state is dropped; then a suspect that was blamed explains its batch's loss;
  /// then the fact is told, and the member ends.
  fn lost(&mut self, kind: LossKind, actions: &mut Vec<Action>) {
    let Some(turn) = self.end() else {
      return;
    };
    let left = turn.left();
    // One action for each entry left, one more where a lone one is blamed, and four that end the
    // loss.
    actions.reserve(left.len().saturating_add(5));
    // An entry that the team gave up was not worked to its end, as an answered one was: what failed
    // it may be what the body panicked on. So a loss beside one is proved against nobody.
    let given_up = turn.lent.iter().any(|lent| lent.given_up);
    let blamed = match (kind, left.as_slice()) {
      (LossKind::Panicked, &[]) => false,
      (LossKind::Panicked, &[(at, _)]) if !given_up => {
        actions.push(Action::Quarantine(at));
        actions.push(Action::Settle(at, OutcomeKind::Blamed));
        true
      }
      _ => {
        turn.ask_again_or_displace(&left, actions);
        false
      }
    };
    actions.push(Action::DropState);
    if blamed && turn.kind == TurnKind::Suspect {
      actions.push(Action::Explain);
    }
    actions.push(Action::Report(Fact::Lost {
      member: self.member,
      kind,
      turn: turn.kind,
      left: left.len(),
      blamed,
      explains: None,
      reason: Utf8Bytes::new(),
    }));
    actions.push(Action::Exit);
    self.exited = true;
  }

  /// The turn in flight, taken out, since its call ended. A call that ends with no turn in flight
  /// is a defect of whoever feeds the ledger: `None`.
  fn end(&mut self) -> Option<InFlight> {
    let turn = self.turn.take();
    debug_assert!(turn.is_some(), "a call ends in a turn that was lent");
    turn
  }

  /// The fact of a stage's first `Ok` since the build, where the build followed a loss. A
  /// suspect's `Ok` recovers nothing: `work` is proved by a fresh turn's, or by a stream's.
  fn recovered(&mut self, kind: TurnKind) -> Option<Fact> {
    if kind == TurnKind::Suspect {
      return None;
    }
    let stage = kind.stage();
    let seen = mem::replace(&mut self.returned_ok[stage.slot()], true);
    if seen || self.member.generation().is_first() {
      return None;
    }
    Some(Fact::Recovered {
      member: self.member,
      stage,
    })
  }
}

impl InFlight {
  /// The entries the body did not answer, and the team did not give up, at their positions, in
  /// order.
  fn left(&self) -> Vec<(usize, Lent)> {
    let mut left = Vec::with_capacity(self.lent.len());
    for (at, &lent) in self.lent.iter().enumerate() {
      if lent.is_left() {
        left.push((at, lent));
      }
    }
    left
  }

  /// After a loss, each entry left is asked again where it can be, and reads `Displaced` where it
  /// cannot. A fresh entry is isolated where it emitted nothing, and a first `prepare` is made
  /// again. A suspect, a stream's item and an `advance` are never asked again: nothing is.
  fn ask_again_or_displace(&self, left: &[(usize, Lent)], actions: &mut Vec<Action>) {
    for &(at, lent) in left {
      let again = match self.kind {
        TurnKind::Fresh => !lent.emitted,
        TurnKind::Prepare => !self.second,
        TurnKind::Suspect | TurnKind::Stream | TurnKind::Advance => false,
      };
      actions.push(if again {
        Action::Isolate(at)
      } else {
        Action::Settle(at, OutcomeKind::Displaced)
      });
    }
  }
}

/// What the suspects of one lost turn share: which state was lost, and whether one of them has
/// been blamed alone, which explains the loss.
pub(crate) struct LostBatch {
  member: Member,
  explained: AtomicBool,
}

impl LostBatch {
  /// The batch of `member`'s lost state.
  pub(crate) fn new(member: Member) -> Self {
    Self {
      member,
      explained: AtomicBool::new(false),
    }
  }

  /// Which state was lost.
  pub(crate) const fn member(&self) -> Member {
    self.member
  }

  /// Sets the bit. `true` where it was clear: this suspect is the first of its batch to be blamed
  /// alone.
  pub(crate) fn explain(&self) -> bool {
    !self.explained.swap(true, Ordering::AcqRel)
  }
}

#[cfg(test)]
mod tests;
