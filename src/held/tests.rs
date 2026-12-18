use std::sync::{
  Arc,
  atomic::{AtomicUsize, Ordering},
};

use super::*;

/// A value whose drop counts itself, and panics, with a payload whose own drop panics where
/// `nested`.
struct Shatters {
  drops: Arc<AtomicUsize>,
  nested: bool,
}

/// A payload whose own drop counts itself, and panics.
struct ShattersAgain(Arc<AtomicUsize>);

impl Drop for ShattersAgain {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    if !std::thread::panicking() {
      panic!("a payload whose drop panics");
    }
  }
}

impl Drop for Shatters {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if self.nested {
      std::panic::panic_any(ShattersAgain(Arc::clone(&self.drops)));
    }
    panic!("a value whose drop panics");
  }
}

/// Whether running `f` unwound.
fn unwinds(f: impl FnOnce()) -> bool {
  std::panic::catch_unwind(AssertUnwindSafe(f)).is_err()
}

#[test]
fn a_held_value_is_let_go_under_a_catch_however_its_place_goes() {
  // Its place's own drop.
  let drops = Arc::new(AtomicUsize::new(0));
  let held = Held::new(Shatters {
    drops: Arc::clone(&drops),
    nested: false,
  });
  assert!(!unwinds(|| drop(held)));
  // The value's drop ran once, and its payload was let go.
  assert_eq!(drops.load(Ordering::SeqCst), 1);

  // On an unwinding path: the place goes while another panic unwinds.
  let drops = Arc::new(AtomicUsize::new(0));
  let held = Held::new(Shatters {
    drops: Arc::clone(&drops),
    nested: false,
  });
  assert!(unwinds(move || {
    let _held = held;
    panic!("an unwind that drops the place");
  }));
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
#[cfg_attr(
  miri,
  ignore = "it leaks a panic payload by design, and Miri reports leaks"
)]
fn a_payload_whose_drop_panics_again_is_forgotten() {
  let drops = Arc::new(AtomicUsize::new(0));
  let held = Held::new(Shatters {
    drops: Arc::clone(&drops),
    nested: true,
  });
  assert!(!unwinds(|| drop(held)));
  // The value's drop ran once, and its payload's drop once: that payload's own payload was
  // forgotten.
  assert_eq!(drops.load(Ordering::SeqCst), 2);
}

#[test]
fn a_taken_value_is_its_takers() {
  let mut held = Held::new(7_u8);
  assert_eq!(held.get(), Some(&7));
  assert_eq!(held.replace(8), Some(7));
  assert_eq!(held.take(), Some(8));
  assert_eq!(held.get(), None);
  assert_eq!(Held::new(9_u8).into_inner(), Some(9));
  assert_eq!(Held::<u8>::empty().into_inner(), None);
}
