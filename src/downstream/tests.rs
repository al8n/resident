use core::num::NonZeroUsize;

use super::*;
use crate::Priority;

#[test]
fn a_parent_names_its_lane_by_its_index() {
  let origin = 7_u32;
  let parent = Parent::new(&origin, Priority::Batch, 4, true, false);
  assert_eq!(parent.lane_index(), 1);
  assert_eq!(*parent.origin(), 7);
  assert_eq!(parent.ordinal(), 4);
  assert!(parent.is_last());
  assert!(!parent.is_tail());
}

#[test]
fn a_fate_names_every_outcome() {
  assert_eq!(Fate::of(OutcomeKind::Answered), Fate::Whole);
  assert!(Fate::Whole.is_whole());
  assert!(!Fate::Whole.is_given_up());
  for kind in [
    OutcomeKind::Blamed,
    OutcomeKind::Quarantined,
    OutcomeKind::Displaced,
    OutcomeKind::Faulted,
    OutcomeKind::Forgotten,
    OutcomeKind::Withdrawn,
    OutcomeKind::Stranded,
    OutcomeKind::Stopped,
    OutcomeKind::Dropped,
  ] {
    let fate = Fate::of(kind);
    assert_eq!(fate, Fate::GivenUp(kind));
    assert!(fate.is_given_up());
    assert!(!fate.is_whole());
  }
}

#[test]
fn a_closed_channel_becomes_downstream_closed() {
  let (tx, rx) = fairlane::bounded::<()>(NonZeroUsize::MIN).expect("a ring of one item");
  drop(rx);
  let Err(closed) = tx.reserve_blocking(fairlane::Single) else {
    panic!("a channel whose receiver is gone grants no room");
  };
  assert_eq!(DownstreamClosed::from(closed).into_inner(), ());
}
