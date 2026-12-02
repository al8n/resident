use typenum::Unsigned;

use super::*;
use crate::Priority;

type Bands = Band<Priority>;

const BANDS: [Bands; 4] = [
  Band::Wake,
  Band::Suspect,
  Band::Work(Priority::Interactive),
  Band::Work(Priority::Batch),
];

#[test]
fn the_two_bands_come_first() {
  assert_eq!(<<Bands as Lane>::N as Unsigned>::USIZE, 4);
  for (index, band) in BANDS.into_iter().enumerate() {
    assert_eq!(band.index(), index);
    assert_eq!(Bands::from_index(index), Some(band));
  }
  assert_eq!(Bands::from_index(4), None);
}

#[test]
fn a_band_is_named_and_is_express_as_the_contract_says() {
  assert_eq!(
    BANDS.map(Bands::as_str),
    ["wake", "suspect", "interactive", "batch"]
  );
  assert_eq!(BANDS.map(Bands::is_express), [true, true, false, false]);
}

#[test]
fn the_callers_express_lane_stays_express() {
  #[derive(Debug, Clone, Copy, PartialEq, Eq)]
  enum Urgent {
    Now,
    Later,
  }

  impl Lane for Urgent {
    type N = typenum::U2;

    fn index(self) -> usize {
      self as usize
    }

    fn from_index(index: usize) -> Option<Self> {
      [Self::Now, Self::Later].get(index).copied()
    }

    fn as_str(self) -> &'static str {
      match self {
        Self::Now => "now",
        Self::Later => "later",
      }
    }

    fn is_express(self) -> bool {
      matches!(self, Self::Now)
    }
  }

  assert!(Band::Work(Urgent::Now).is_express());
  assert!(!Band::Work(Urgent::Later).is_express());
  assert_eq!(Band::Work(Urgent::Later).index(), 3);
  assert_eq!(
    Band::<Urgent>::from_index(3),
    Some(Band::Work(Urgent::Later))
  );
}
