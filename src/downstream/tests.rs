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
