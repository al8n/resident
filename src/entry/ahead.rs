//! What an item is that rests between its stream's queue and its turns.

use crate::{Claim, claim::Guarded};

/// One item in nobody's hands: its payload, its claim, and the copy of what it is filed under that
/// the next member to have it is given.
pub(crate) type Kept<I, G> = (I, Guarded<G>, <G as Claim>::Origin);
