//! The team's blamed fingerprints, each with the loss that blamed it.

use std::collections::{HashMap, VecDeque};

use crate::{
  Fingerprint, Loss,
  sync::{AtomicUsize, Mutex, Ordering, lock},
};

/// The team's set of blamed fingerprints, each with the loss that blamed it, the oldest out first:
/// its members share it, and so will its producers.
///
/// No code of a caller's runs under its lock: a fingerprint and a loss are the crate's own values,
/// and a loss that leaves is dropped there. Nothing answers in the order of its hashed map.
pub(crate) struct Quarantine {
  /// How many fingerprints it remembers.
  capacity: usize,
  held: Mutex<Held>,
  /// How many fingerprints it holds: written under the lock, and read with none.
  count: AtomicUsize,
}

/// What a quarantine holds.
struct Held {
  /// The fingerprints, in the order they were blamed.
  order: VecDeque<Fingerprint>,
  /// Each fingerprint's loss.
  losses: HashMap<Fingerprint, Loss>,
}

impl Quarantine {
  /// A quarantine that remembers `capacity` fingerprints, the oldest out first. One of no capacity
  /// remembers nothing.
  pub(crate) fn new(capacity: usize) -> Self {
    Self {
      capacity,
      held: Mutex::new(Held {
        order: VecDeque::new(),
        losses: HashMap::new(),
      }),
      count: AtomicUsize::new(0),
    }
  }

  /// Blames `fingerprint` for `loss`. One that is already there keeps its place, and its first
  /// loss.
  pub(crate) fn add(&self, fingerprint: Fingerprint, loss: Loss) {
    if self.capacity == 0 {
      return;
    }
    let mut held = lock(&self.held);
    if held.losses.contains_key(&fingerprint) {
      return;
    }
    if held.order.len() >= self.capacity
      && let Some(oldest) = held.order.pop_front()
    {
      held.losses.remove(&oldest);
    }
    held.order.push_back(fingerprint);
    held.losses.insert(fingerprint, loss);
    self.count.store(held.order.len(), Ordering::Release);
  }

  /// Whether it remembers anything at all.
  pub(crate) const fn remembers(&self) -> bool {
    self.capacity != 0
  }

  /// Whether it holds nothing: one read of a count, with no lock.
  pub(crate) fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// How many fingerprints it holds: one read of a count, with no lock.
  pub(crate) fn len(&self) -> usize {
    self.count.load(Ordering::Acquire)
  }

  /// The loss that `fingerprint` was blamed for, while it is remembered.
  pub(crate) fn blamed(&self, fingerprint: &Fingerprint) -> Option<Loss> {
    lock(&self.held).losses.get(fingerprint).cloned()
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
