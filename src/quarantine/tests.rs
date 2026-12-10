use smol_bytes::Utf8Bytes;

use super::*;
use crate::{Generation, LossKind, Member, MemberIndex};

fn fingerprint(byte: u8) -> Fingerprint {
  Fingerprint::new([byte; 32])
}

/// The loss of a state of member `index`, with `in_hand` items.
fn loss(index: u32, in_hand: usize) -> Loss {
  Loss::new(
    Utf8Bytes::from("decode"),
    Member::new(MemberIndex::new(index), Generation::new(0)),
    LossKind::Panicked,
    in_hand,
    Utf8Bytes::from("boom"),
  )
}

#[test]
fn a_quarantine_remembers_its_newest_fingerprints() {
  let quarantine = Quarantine::new(2);
  assert!(quarantine.is_empty());
  quarantine.add(fingerprint(1), loss(0, 1));
  quarantine.add(fingerprint(2), loss(1, 1));
  quarantine.add(fingerprint(3), loss(2, 1));
  assert!(!quarantine.is_empty());
  assert_eq!(quarantine.len(), 2);
  assert_eq!(quarantine.blamed(&fingerprint(1)), None);
  assert_eq!(quarantine.blamed(&fingerprint(2)), Some(loss(1, 1)));
  assert_eq!(quarantine.blamed(&fingerprint(3)), Some(loss(2, 1)));
}

#[test]
fn a_fingerprint_keeps_its_first_loss() {
  let quarantine = Quarantine::new(2);
  quarantine.add(fingerprint(1), loss(0, 1));
  quarantine.add(fingerprint(2), loss(1, 1));
  // Blamed again: its first loss stands, and so does its place, the oldest.
  quarantine.add(fingerprint(1), loss(3, 2));
  assert_eq!(quarantine.len(), 2);
  assert_eq!(quarantine.blamed(&fingerprint(1)), Some(loss(0, 1)));
  quarantine.add(fingerprint(3), loss(2, 1));
  assert_eq!(quarantine.blamed(&fingerprint(1)), None);
  assert_eq!(quarantine.blamed(&fingerprint(2)), Some(loss(1, 1)));
}

#[test]
fn a_quarantine_of_no_capacity_remembers_nothing() {
  let quarantine = Quarantine::new(0);
  quarantine.add(fingerprint(1), loss(0, 1));
  assert!(quarantine.is_empty());
  assert_eq!(quarantine.len(), 0);
  assert_eq!(quarantine.blamed(&fingerprint(1)), None);
}
