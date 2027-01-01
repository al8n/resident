//! What travels in a team's queue: an item, its guarded claim, the member's copy of the origin,
//! and optional suspect or stream-ending metadata.

use core::panic::AssertUnwindSafe;
use std::panic::{catch_unwind, resume_unwind};

use crate::{Claim, catch::discard, claim::Guarded, ledger::LostBatch, sync::Arc};

/// What travels in a pooled team's queue: an item, its claim's guard, and the member's own copy of
/// what the item's outputs are filed under. A suspect's envelope also carries the lost batch it was
/// let go with; its first place is its guard's.
///
/// Its drop never unwinds: a channel drops what it still holds with no catch of its own, and a
/// second panic in one teardown aborts the process. So the claim's guard reads `Dropped` first, as
/// its caller waits for that; then the payload, and the copy of the origin, are let go, each under
/// a catch of its own, and what they panicked with is disposed of.
pub(crate) struct Envelope<I, G: Claim> {
  item: Option<I>,
  claim: Option<Guarded<G>>,
  /// The member's own copy of the claim's origin, cloned once at the send.
  origin: Option<G::Origin>,
  /// A suspect's lost batch.
  batch: Option<Arc<LostBatch>>,
  /// Whether the item ends its stream. A pooled team's never does.
  last: bool,
}

impl<I, G: Claim> Envelope<I, G> {
  /// A fresh item's envelope, which guards its claim. The claim's `origin` is read once, here, on
  /// the sender's thread, and cloned once for the member that will take the item.
  ///
  /// Both calls are the sender's own, and are not caught: where either unwinds, the claim and what
  /// was read of it are dropped as [`Guarded::with_copy`] says, the item is dropped under a catch
  /// of its own, with nobody to tell, and only then does the panic go on, as it was.
  pub(crate) fn new(item: I, claim: G) -> Self {
    // The closure owns the claim, which its guard's door lets go on an unwind of its own, and
    // writes nothing of the crate's.
    let (claim, origin) = match catch_unwind(AssertUnwindSafe(move || Guarded::with_copy(claim))) {
      Ok(guarded) => guarded,
      Err(panic) => {
        discard(item);
        resume_unwind(panic)
      }
    };
    Self {
      item: Some(item),
      claim: Some(claim),
      origin: Some(origin),
      batch: None,
      last: false,
    }
  }

  /// The same envelope, whose item ends its stream.
  pub(crate) const fn ending(mut self) -> Self {
    self.last = true;
    self
  }

  /// Whether the item ends its stream.
  pub(crate) const fn is_last(&self) -> bool {
    self.last
  }

  /// A suspect's envelope: its claim's guard, which keeps its first place; `origin`, the member's
  /// copy, taken back from the turn it was lent to; and `batch`, the lost batch it was let go with.
  pub(crate) fn suspect(
    item: I,
    claim: Guarded<G>,
    origin: G::Origin,
    batch: Arc<LostBatch>,
  ) -> Self {
    Self {
      item: Some(item),
      claim: Some(claim),
      origin: Some(origin),
      batch: Some(batch),
      last: false,
    }
  }

  /// A suspect's lost batch. `None` for a fresh item.
  pub(crate) const fn batch(&self) -> Option<&Arc<LostBatch>> {
    self.batch.as_ref()
  }

  /// Takes the envelope apart, once: the payload, its claim's guard, and the member's copy of the
  /// origin. Whoever opens it reads [`batch`](Self::batch) before.
  pub(crate) fn open(mut self) -> (I, Guarded<G>, G::Origin) {
    let item = self
      .item
      .take()
      .expect("an envelope holds its item until it is opened");
    let claim = self
      .claim
      .take()
      .expect("an envelope holds its claim until it is opened");
    let origin = self
      .origin
      .take()
      .expect("an envelope holds its origin until it is opened");
    (item, claim, origin)
  }
}

impl<I, G: Claim> Drop for Envelope<I, G> {
  fn drop(&mut self) {
    // Its guard settles `Dropped`, and lets its own origin go, each under a catch of its own.
    drop(self.claim.take());
    if let Some(item) = self.item.take() {
      discard(item);
    }
    if let Some(origin) = self.origin.take() {
      discard(origin);
    }
  }
}
