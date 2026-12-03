#![allow(dead_code, reason = "driven from part 1e")]
//! What a member tells its supervisor.

use smol_bytes::Utf8Bytes;

use crate::{
  LossKind, Member,
  ledger::{Stage, TurnKind},
};

/// What a member tells its supervisor: a fact, in the past tense.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Fact {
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
    /// Whether one of them was blamed.
    blamed: bool,
    /// The lost state this loss explains: a suspect's, where it was the first of its batch to be
    /// blamed alone. The driver writes it at `Explain`; the ledger leaves `None`.
    explains: Option<Member>,
    /// What was said. The driver writes it; the ledger leaves it empty.
    reason: Utf8Bytes,
  },
  /// A stage's first `Ok` since a build that followed a loss.
  Recovered {
    /// Whose stage.
    member: Member,
    /// The stage.
    stage: Stage,
  },
}
