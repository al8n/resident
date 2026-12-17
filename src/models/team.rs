//! The team's record and its live caps, between the team's handles, its members and its driver.

use core::{num::NonZeroUsize, time::Duration};

use loom::{
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  thread,
};

use super::model;
use crate::{
  Priority, Stopping,
  driver::{Raised, Stop},
  pooled::{Band, Caps, LiveQuota},
};

const fn graceful() -> Raised {
  Raised {
    stopping: Stopping::Graceful,
    limit: None,
  }
}

const fn aborting() -> Raised {
  Raised {
    stopping: Stopping::Aborting,
    limit: Some(Duration::from_secs(1)),
  }
}

#[test]
fn r31_two_stops_raised_beside_two_takes() {
  model(|| {
    let stop = Arc::new(Stop::new());
    let gracefully = {
      let stop = Arc::clone(&stop);
      thread::spawn(move || stop.raise(graceful()))
    };
    let abortingly = {
      let stop = Arc::clone(&stop);
      thread::spawn(move || stop.raise(aborting()))
    };
    let driver = {
      let stop = Arc::clone(&stop);
      thread::spawn(move || [stop.take(), stop.take()])
    };

    gracefully.join().unwrap();
    abortingly.join().unwrap();
    let taken = driver.join().unwrap();
    // What the two takes left is the next take's.
    let answers: Vec<Raised> = taken.into_iter().chain([stop.take()]).flatten().collect();
    // The abort is never lost, and keeps its grace: a take that answers both stops answers the
    // abort. Every stop raised is answered, alone or merged into the abort.
    assert!(answers.contains(&aborting()));
    assert!(
      answers
        .iter()
        .all(|raised| *raised == graceful() || *raised == aborting())
    );
  });
}

#[test]
fn a_live_cap_against_a_take() {
  model(|| {
    let two = NonZeroUsize::new(2).unwrap();
    let batch = Band::Work(Priority::Batch);
    let resolved = crate::fixtures::resolved(1, 4);
    let caps = Arc::new(Caps::new(&resolved));
    let written = Arc::new(AtomicBool::new(false));

    let setter = {
      let caps = Arc::clone(&caps);
      let written = Arc::clone(&written);
      thread::spawn(move || {
        caps.set(Priority::Batch, two);
        written.store(true, Ordering::SeqCst);
      })
    };
    let member = {
      let caps = Arc::clone(&caps);
      let written = Arc::clone(&written);
      thread::spawn(move || {
        let mut quota = LiveQuota::new(&caps);
        for _ in 0..3 {
          // A take that began after the set returned reads the new cap.
          let after = written.load(Ordering::SeqCst);
          let limit = quota.take(&caps).limit_for(batch);
          if after {
            assert_eq!(limit, two.get());
          }
        }
        quota
      })
    };

    setter.join().unwrap();
    let mut quota = member.join().unwrap();
    // A quota made at the moved version holds the new cap.
    assert_eq!(quota.take(&caps).limit_for(batch), two.get());
  });
}
