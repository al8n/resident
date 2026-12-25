use std::rc::Rc;

use super::*;

/// A roster of a law's own: each place where somebody stands, with its count of open streams.
struct Stood(BTreeMap<MemberIndex, usize>);

impl Stood {
  fn new<const N: usize>(places: [(u32, usize); N]) -> Self {
    Self(places.map(|(at, open)| (index(at), open)).into())
  }
}

impl Roster for Stood {
  fn standing(&self) -> Vec<MemberIndex> {
    self.0.keys().copied().collect()
  }

  fn open_streams_of(&self, index: MemberIndex) -> Option<usize> {
    self.0.get(&index).copied()
  }
}

/// Names the member whose place is its key, where that member stands.
#[derive(Debug, PartialEq, Eq)]
struct ByKey;

impl Placer<u64> for ByKey {
  fn place(&self, key: &u64, members: &Members<'_>) -> Option<MemberIndex> {
    members
      .iter()
      .find(|member| u64::from(member.get()) == *key)
  }
}

fn index(at: u32) -> MemberIndex {
  MemberIndex::new(at)
}

/// Whether the partitioner's streams keep their members.
fn pins<K, C, M: Mobility<u64>, U>(_: &Partitioner<K, C, M, U>) -> bool {
  M::PINS
}

#[test]
fn members_reads_who_stands_and_what_each_has_open() {
  let stood = Stood::new([(0, 3), (2, 0)]);
  let members = Members(&stood);
  assert!(members.iter().eq([index(0), index(2)]));
  assert_eq!(members.open_streams(index(0)), Some(3));
  assert_eq!(members.open_streams(index(1)), None);
  assert_eq!(members.open_streams(index(2)), Some(0));
}

#[test]
fn pull_names_nobody() {
  let stood = Stood::new([(0, 0)]);
  // A key that is not sized, too.
  assert_eq!(Pull.place("key", &Members(&stood)), None);
}

#[test]
fn new_moves_its_states_and_pulls() {
  let partitioner = Partitioner::<u64, u64>::new();
  assert!(!pins(&partitioner));
  let Pull = partitioner.into_placer();
  assert!(!pins(&Partitioner::<u64, u64>::default()));
}

#[test]
fn pinned_keeps_its_placer() {
  let partitioner = Partitioner::<u64, u64>::new().with_placer(ByKey).pinned();
  assert!(pins(&partitioner));
  assert_eq!(partitioner.placer(), &ByKey);
}

#[test]
fn with_placer_keeps_its_mobility() {
  let partitioner = Partitioner::<u64, u64>::new().pinned().with_placer(ByKey);
  assert!(pins(&partitioner));
  let stood = Stood::new([(0, 0), (1, 0)]);
  let members = Members(&stood);
  assert_eq!(partitioner.placer().place(&1, &members), Some(index(1)));
  assert_eq!(partitioner.placer().place(&2, &members), None);
  assert_eq!(partitioner.into_placer(), ByKey);
}

#[test]
fn a_movable_state_rests_with_its_stream() {
  let mut shelf = BTreeMap::new();
  let rests = <Movable as Mobility<u64>>::rest(7, 1, &mut shelf);
  assert!(shelf.is_empty());
  assert_eq!(
    <Movable as Mobility<u64>>::take(7, rests, &mut shelf),
    Some(1)
  );
}

#[test]
fn a_pinned_state_rests_on_its_members_shelf() {
  // A state that is not `Send`.
  let mut shelf = BTreeMap::new();
  <Pinned as Mobility<Rc<u64>>>::rest(7, Rc::new(1), &mut shelf);
  <Pinned as Mobility<Rc<u64>>>::rest(8, Rc::new(2), &mut shelf);
  assert_eq!(shelf.len(), 2);
  let taken = <Pinned as Mobility<Rc<u64>>>::take(7, (), &mut shelf);
  assert_eq!(taken.as_deref(), Some(&1));
  assert_eq!(<Pinned as Mobility<Rc<u64>>>::take(7, (), &mut shelf), None);
  assert_eq!(shelf.len(), 1);
}
