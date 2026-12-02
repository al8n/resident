//! One item's obligation.

use crate::Outcome;

/// One item's obligation, which the caller implements: it is consumed by the item's one outcome.
pub trait Claim: Send + 'static {
  /// What settles the item: the body's own word.
  type Answer;
  /// A failure of the body's that is not one item's.
  type Fault;
  /// What an output made from the item is filed under.
  type Origin: Clone + Send + Sync + 'static;

  /// What an output made from the item is filed under.
  fn origin(&self) -> Self::Origin;

  /// Whether the caller let go of the item. A withdrawn item that has not been worked yet reads
  /// [`Withdrawn`](crate::Unanswered::Withdrawn).
  fn is_withdrawn(&self) -> bool {
    false
  }

  /// Reports the item's one outcome. It must not block.
  fn settle(self, outcome: Outcome<Self::Answer, Self::Fault>);
}
