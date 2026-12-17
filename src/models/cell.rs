//! A cell's protocol, between a member that takes its thing out for one poll and puts it back, and
//! a driver that passes the thing on and closes the cell.

use loom::{
  sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
  },
  thread,
};

use super::model;
use crate::{
  Fate, OutcomeKind,
  cell::{Back, DownstreamCell, Owed, Slot, Taken},
};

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

#[test]
fn r22_a_clone_against_the_close_of_its_downstream_cell() {
  model(|| {
    let drops = Arc::new(AtomicUsize::new(0));
    let cell = Arc::new(DownstreamCell::<Counted, ()>::new());
    assert!(
      cell
        .fill(Counted(Arc::clone(&drops)), &mut Vec::new())
        .is_ok()
    );

    let member = {
      let cell = Arc::clone(&cell);
      thread::spawn(move || {
        if let Taken::Held((clone, parked)) = cell.take(None) {
          // A cell that was closed meanwhile hands the clone back, and this thread lets it go.
          let _ = cell.put(clone, parked);
        }
      })
    };
    let driver = {
      let cell = Arc::clone(&cell);
      let drops = Arc::clone(&drops);
      thread::spawn(move || {
        // Whichever clone each door answers is this thread's to let go.
        let _ = cell.pass_on(Counted(drops), &mut Vec::new());
        drop(cell.close(&mut Vec::new()).rested);
      })
    };

    member.join().unwrap();
    driver.join().unwrap();
    // Each clone was let go exactly once, by whoever was handed it: none rests in the closed cell,
    // which is still alive here.
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    assert!(matches!(cell.take(None), Taken::Closed));
  });
}

#[test]
fn r22_a_mark_follows_the_act_in_flight() {
  model(|| {
    let x = (0, 7);
    let log = Arc::new(Mutex::new(Vec::new()));
    let cell = Arc::new(DownstreamCell::<u8, u8>::new());
    assert!(cell.fill(1, &mut Vec::new()).is_ok());

    let member = {
      let cell = Arc::clone(&cell);
      let log = Arc::clone(&log);
      thread::spawn(move || {
        if let Taken::Held((clone, parked)) = cell.take(Some(x)) {
          log.lock().unwrap().push("act");
          // A mark that the driver left for this act comes back with the clone.
          if let Err(Back { owed: Some(_), .. }) = cell.put(clone, parked) {
            log.lock().unwrap().push("mark");
          }
        }
      })
    };
    let driver = {
      let cell = Arc::clone(&cell);
      let log = Arc::clone(&log);
      thread::spawn(move || {
        let closing = cell.close(&mut Vec::new());
        // X is settled: its mark waits for the act in flight, or is told at once.
        let owed = Owed {
          origin: 7,
          first: x,
          fate: Fate::GivenUp(OutcomeKind::Stopped),
        };
        let withheld = closing.in_flight == Some(x) && cell.withhold(owed).is_ok();
        if !withheld {
          log.lock().unwrap().push("mark");
        }
      })
    };

    member.join().unwrap();
    driver.join().unwrap();
    // X's mark is logged once, and after the act, where an act was logged.
    let log = log.lock().unwrap().clone();
    assert!(log == ["mark"] || log == ["act", "mark"], "{log:?}");
  });
}
