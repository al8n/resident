//! An item's address: the key whose stream it belongs to, the scope of that stream, and whether the
//! item ends it.

use std::sync::Arc;

use crate::claim::discard;

/// Where an item goes: its key, whose items are worked one at a time and in order; the scope that
/// its stream belongs to, where it has one; and whether it ends that stream.
///
/// The key and the scope are shared: a clone of an address clones neither.
///
/// # Its lane
///
/// An address names no lane. The item that opens a stream decides the stream's lane, by its reserve,
/// and every later item of that stream is worked in it, whatever lane its own reserve names: see
/// [`Producer`](super::Producer).
///
/// # Its scope
///
/// A scope tells one stream of a key from the next, such as a batch, a session or an epoch. A key's
/// scopes stand in their order:
///
/// - a scope is later than no scope;
/// - an address with no scope is the same as the latest scope that its key has seen;
/// - a later scope gives the key's earlier stream up: what is queued of it reads
///   [`Superseded`](crate::Displacement::Superseded), and the later stream starts once the earlier
///   one's state is dropped. Where the earlier stream's ending item is reserved or sent already,
///   that stream completes first, and the later one starts after it. A member that was taken out of
///   service is waited for no longer: its thread cannot be ended, and may still run with the earlier
///   stream's state while another member starts the later one;
/// - an item of an earlier scope is refused, as `Superseded` too;
/// - an item of a scope that was released is refused as
///   [`Released`](crate::Displacement::Released), for as long as the team remembers the release: see
///   [`Producer`](super::Producer).
///
/// So a caller that feeds one key from two places, or that sends an ending item again, gives each
/// stream a scope of its own. And one that releases scopes names a scope on every item: a release
/// is remembered by its scope and not by its key, and an item that names none is not refused once
/// its key's last stream has ended and each scope that the key has seen is released.
#[derive(Debug)]
pub struct Address<K, C> {
  key: Arc<K>,
  scope: Option<Arc<C>>,
  ends: bool,
}

impl<K, C> Address<K, C> {
  /// The address of an item of `key`, with no scope, which does not end its stream.
  pub fn new(key: K) -> Self {
    Self {
      key: Arc::new(key),
      scope: None,
      ends: false,
    }
  }

  /// The same address, under `scope`: the scope that its stream belongs to.
  #[must_use]
  pub fn under(mut self, scope: C) -> Self {
    self.scope = Some(Arc::new(scope));
    self
  }

  /// The same address, of an item that ends its key's stream.
  ///
  /// The stream is sealed as this item *reserves*, before it has room, and not as it is sent. An
  /// item that reserves later opens the key's next stream. And what of this stream is not settled
  /// as its ending item settles reads [`Displaced`](crate::Unanswered::Displaced) with
  /// [`Ended`](crate::Displacement::Ended), an item that is sent after that included. So reserve
  /// the ending item once every other item of its stream is sent.
  #[must_use]
  pub fn ending(mut self) -> Self {
    self.ends = true;
    self
  }

  /// The key whose stream this item belongs to.
  pub(crate) const fn key(&self) -> &Arc<K> {
    &self.key
  }

  /// The scope of the stream, where this item names one.
  pub(crate) const fn scope(&self) -> Option<&Arc<C>> {
    self.scope.as_ref()
  }

  /// Whether this item ends its stream.
  pub(crate) const fn ends(&self) -> bool {
    self.ends
  }
}

// By hand, with no bound on `K` or `C`: both are shared.
impl<K, C> Clone for Address<K, C> {
  fn clone(&self) -> Self {
    Self {
      key: Arc::clone(&self.key),
      scope: self.scope.clone(),
      ends: self.ends,
    }
  }
}

/// An address that a future of the crate's keeps past the borrow it was made from. The last handle
/// on its key, or on its scope, runs a drop of the caller's: however this goes, each is let go
/// under a catch of its own, with nobody to tell.
pub(crate) struct HeldAddress<K, C>(Option<Address<K, C>>);

impl<K, C> HeldAddress<K, C> {
  /// Keeps a clone of `address`.
  pub(crate) fn of(address: &Address<K, C>) -> Self {
    Self(Some(address.clone()))
  }

  /// The address.
  pub(crate) const fn get(&self) -> &Address<K, C> {
    self.0.as_ref().expect("an address is kept until it goes")
  }
}

impl<K, C> Drop for HeldAddress<K, C> {
  /// Never unwinds.
  fn drop(&mut self) {
    let Some(Address { key, scope, .. }) = self.0.take() else {
      return;
    };
    discard(key);
    if let Some(scope) = scope {
      discard(scope);
    }
  }
}

#[cfg(test)]
mod tests;
