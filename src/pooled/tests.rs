use typenum::Unsigned;

use super::*;
use crate::{Fault, Outcome, OutcomeKind, Priority, Turn, Work, claim::Claims};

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

/// The name of each outcome a claim was settled with, in order.
type Log = std::sync::Arc<std::sync::Mutex<Vec<OutcomeKind>>>;

/// A claim that keeps the name of each outcome it is settled with, and whose `settle` panics where
/// it is asked to.
struct Counted {
  log: Log,
  panics: bool,
}

impl Claim for Counted {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, outcome: Outcome<(), ()>) {
    self.log.lock().unwrap().push(outcome.kind());
    if self.panics {
      panic!("a settle that panics");
    }
  }
}

/// A payload whose drop panics where it is asked to, and never in a drop that an unwind runs.
struct Payload {
  panics: bool,
}

impl Drop for Payload {
  fn drop(&mut self) {
    if self.panics && !std::thread::panicking() {
      panic!("a payload whose drop panics");
    }
  }
}

type Queued = Envelope<Payload, Counted>;

const CAPACITY: NonZeroUsize = NonZeroUsize::MIN.saturating_add(3);

/// A fresh item's envelope, whose payload's drop and whose claim's `settle` each panic where they
/// are asked to; and its claim's log.
fn envelope(payload_panics: bool, settle_panics: bool) -> (Queued, Log) {
  let log = Log::default();
  let claim = Counted {
    log: Log::clone(&log),
    panics: settle_panics,
  };
  let payload = Payload {
    panics: payload_panics,
  };
  (Envelope::new(payload, claim), log)
}

fn names(log: &Log) -> Vec<OutcomeKind> {
  log.lock().unwrap().clone()
}

/// Queues `envelopes` in a real channel, in their order, and drops its last receiver under a
/// catch, its sender still alive: that drop is what lets the queued envelopes go. It answers
/// whether that drop returned.
fn teardown(envelopes: impl IntoIterator<Item = Queued>) -> bool {
  let (tx, rx) = fairlane::bounded::<Queued>(CAPACITY).expect("a capacity of four is held");
  for envelope in envelopes {
    assert!(tx.try_send(fairlane::Single, envelope).is_ok());
  }
  let returned = catch_unwind(AssertUnwindSafe(move || drop(rx))).is_ok();
  drop(tx);
  returned
}

#[test]
fn p35_a_teardown_with_envelopes_queued_returns() {
  let (first, first_log) = envelope(true, false);
  let (second, second_log) = envelope(false, true);
  let (third, third_log) = envelope(false, false);
  assert!(teardown([first, second, third]));
  assert_eq!(names(&first_log), [OutcomeKind::Dropped]);
  assert_eq!(names(&second_log), [OutcomeKind::Dropped]);
  assert_eq!(names(&third_log), [OutcomeKind::Dropped]);
}

#[test]
fn p35_one_envelope_whose_payload_panics_leaves_the_teardown_whole() {
  let (only, log) = envelope(true, false);
  assert!(teardown([only]));
  assert_eq!(names(&log), [OutcomeKind::Dropped]);
}

/// Compiles where `C` can be shared between threads, and `E` sent to one.
fn shared_and_sent<C: Send + Sync, E: Send>() {}

#[test]
fn the_claims_are_shared_and_an_envelope_of_a_send_payload_is_sent() {
  shared_and_sent::<Claims<Counted>, Queued>();
}

/// A body that is never called: the law below reads its turn's type alone.
struct Unworked;

impl Work for Unworked {
  type Item = u32;
  type Output = ();
  type Answer = ();
  type Fault = ();
  type Stream = ();

  fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<()>> {
    Ok(())
  }
}

/// Compiles where `T` can be sent to another thread.
fn sent<T: Send>() {}

#[test]
fn a_turn_of_items_that_are_sync_is_sent() {
  sent::<Turn<'_, Unworked>>();
}
