//! A cell's protocol, between a member that takes its thing out for one poll and puts it back, and
//! a driver that passes the thing on and closes the cell.

use loom::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  thread,
};

use super::model;
use crate::cell::{Slot, Taken};

/// A thing that counts its own drop, in loom's atomics.
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn r22_a_poll_of_a_door_against_the_close_of_its_cell() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let slot = Arc::new(Slot::new());
    assert!(slot.fill(Counted(Arc::clone(&drops))).is_ok());

    let member = {
      let slot = Arc::clone(&slot);
      thread::spawn(move || {
        if let Taken::Held(thing) = slot.take() {
          // A slot that was closed meanwhile hands the thing back, and this thread lets it go.
          let _ = slot.put(thing);
        }
      })
    };
    let driver = {
      let slot = Arc::clone(&slot);
      let drops = Arc::clone(&drops);
      thread::spawn(move || {
        // Whichever thing each door answers is this thread's to let go.
        let _ = slot.swap_where(Counted(drops), |_| true);
        let _ = slot.close();
      })
    };

    member.join().unwrap();
    driver.join().unwrap();
    // Each of the two things was let go exactly once, by whoever was handed it: nothing rests in
    // the closed slot, which is still alive here.
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    assert!(matches!(slot.take(), Taken::Closed));
  });
}
