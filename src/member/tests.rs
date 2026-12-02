use super::*;

#[test]
fn a_member_index_displays_as_its_number() {
  assert_eq!(MemberIndex::new(2).to_string(), "2");
}

#[test]
fn generation_zero_is_the_launch() {
  assert!(Generation::new(0).is_first());
  assert!(!Generation::new(1).is_first());
  assert_eq!(Generation::new(3).get(), 3);
}

#[test]
fn a_member_reads_its_place_and_its_generation() {
  let member = Member::new(MemberIndex::new(2), Generation::new(1));
  assert_eq!(member.index(), MemberIndex::new(2));
  assert_eq!(member.generation(), Generation::new(1));
}
