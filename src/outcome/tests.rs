use super::*;
use crate::fixtures::KINDS;

#[test]
fn every_kind_has_a_place_of_its_own() {
  let places = KINDS.map(OutcomeKind::index);
  assert_eq!(places, core::array::from_fn(|at| at));
}
