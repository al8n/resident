//! What a member, or the flusher, tells its supervisor, with the turn kinds and body stages those
//! facts name.

use packvec::Utf8Bytes;

use crate::{LossKind, Member, Stopping, Unbuilt};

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

/// What a member, or the flusher, tells its supervisor: a fact, in the past tense.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Fact {
  /// A member's state stands.
  Built(Member),
  /// A build gave no state. `Ok`: what it answered, with its error as text. `Err`: it panicked,
  /// and this is the panic's message.
  Unbuilt(Member, Result<Unbuilt<Utf8Bytes>, Utf8Bytes>),
  /// A member handled the loss of its own state.
  Lost {
    /// Whose state was lost.
    member: Member,
    /// `Panicked`, or `Declared` for the body's own word.
    kind: LossKind,
    /// The kind of the turn: it names the stage the loss is counted on.
    turn: TurnKind,
    /// How many claims the turn still held when its call ended.
    left: usize,
    /// Whether one of them was blamed. The ledger answers whether it blames one; the driver writes
    /// whether the settle that blames it found the claim, since a claim that the supervisor settled
    /// first was blamed by nobody.
    blamed: bool,
    /// The lost state this loss explains: a suspect's, where it was the first of its batch to be
    /// blamed alone. The driver writes it at `Explain`; the ledger leaves `None`.
    explains: Option<Member>,
    /// What was said. The driver writes it; the ledger leaves it empty.
    reason: Utf8Bytes,
  },
  /// A member is gone, and stated no end: a death nothing caught, or the end of a fenced task.
  Crashed(Member),
  /// A stage's first `Ok` since a build that followed a loss.
  Recovered {
    /// Whose stage.
    member: Member,
    /// The stage.
    stage: Stage,
  },
  /// A thread that was out of service returned. Its state is already dropped.
  Late(Member),
  /// A member ended as it was told.
  Exited {
    /// The member.
    member: Member,
    /// Whether it stopped gracefully, or at an abort.
    stopping: Stopping,
  },
  /// The flusher's last flush has returned, or has panicked: the flusher's generation.
  Flushed(u64),
  /// The flusher's exit guard was dropped with no stated end: the flusher's generation.
  FlusherEnded(u64),
}
