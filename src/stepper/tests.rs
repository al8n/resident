use core::{task::Waker, time::Duration};
use std::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc,
  },
  task::Wake,
  thread,
};

use super::*;
use crate::{
  fixtures::Counter,
  park::{MemberWaker, park},
};

/// Upper bound each test waits for a step or thread transition before declaring a hang.
const LIMIT: Duration = Duration::from_secs(3);

/// A resident at index `index`, generation 0.
const fn resident(index: u32) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(0))
}

/// Runs one `core.step` on a helper thread with a timeout so a hung scheduler fails cleanly.
fn step_timed(
  core: &Arc<Core>,
  waker: Waker,
  choose: impl FnOnce(&[Member]) -> Member + Send + 'static,
) -> bool {
  let core_for_thread = Arc::clone(core);
  let (tx, rx) = mpsc::channel();
  let handle = thread::spawn(move || {
    let stepped = core_for_thread.step(&waker, choose);
    let _ = tx.send(stepped);
  });
  match rx.recv_timeout(LIMIT) {
    Ok(stepped) => {
      handle.join().expect("step helper thread did not panic");
      stepped
    }
    Err(_) => {
      core.release();
      panic!("stepper core step did not return within {LIMIT:?}");
    }
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_wake_inside_a_run_is_kept() {
  let core = Core::new();
  let r = resident(0);
  core.enroll(r);

  let (done_tx, done_rx) = mpsc::channel();
  let core_thread = Arc::clone(&core);
  let handle = thread::spawn(move || {
    // First park claims the initial run turn.
    core_thread.parked(r);
    // Wake arrives while the resident is running.
    core_thread.runnable(r);
    // Park at end of turn 1: the wake inside the run must keep the resident runnable.
    core_thread.parked(r);
    let _ = done_tx.send(());
    core_thread.ended(r);
  });
  core.activate(r);

  // First step runs turn 1 until the second park.
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  }));

  // Second step must still see `r` as runnable (not parked).
  let second = step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  });
  if !second {
    core.release();
  }
  assert!(second, "a wake that arrived during a run must not be lost");
  assert_eq!(
    done_rx.recv_timeout(LIMIT),
    Ok(()),
    "resident must finish its second run"
  );
  handle.join().expect("resident thread joined cleanly");
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_held_resident_is_never_chosen() {
  let core = Core::new();
  let r1 = resident(0);
  let r2 = resident(1);
  core.enroll(r1);
  core.enroll(r2);
  core.hold(r1);

  let (r1_tx, r1_rx) = mpsc::channel();
  let (r2_tx, r2_rx) = mpsc::channel();

  let core1 = Arc::clone(&core);
  let h1 = thread::spawn(move || {
    core1.parked(r1);
    let _ = r1_tx.send(());
    core1.ended(r1);
  });
  let core2 = Arc::clone(&core);
  let h2 = thread::spawn(move || {
    core2.parked(r2);
    let _ = r2_tx.send(());
    core2.ended(r2);
  });
  core.activate(r1);
  core.activate(r2);

  // A wake on a held resident still does not make it selectable.
  core.runnable(r1);

  let (wakes, task_waker) = Counter::waker();
  assert!(step_timed(&core, task_waker.clone(), move |ready| {
    assert_eq!(ready, [r2]);
    ready[0]
  }));
  assert_eq!(r2_rx.recv_timeout(LIMIT), Ok(()));
  h2.join().expect("r2 joined");

  // Only held r1 remains: step reports all parked and stores task_waker.
  assert!(!step_timed(&core, task_waker.clone(), |ready| {
    panic!("held resident must not be chosen: {ready:?}");
  }));
  assert!(r1_rx.try_recv().is_err());

  // Releasing the hold wakes the task waker and lets r1 be chosen.
  let before = wakes.wakes();
  core.let_run(r1);
  assert_eq!(wakes.wakes(), before + 1);
  assert!(step_timed(&core, task_waker, move |ready| {
    assert_eq!(ready, [r1]);
    ready[0]
  }));
  assert_eq!(r1_rx.recv_timeout(LIMIT), Ok(()));
  h1.join().expect("r1 joined");
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_gate_holds_a_resident_as_parked() {
  let core = Core::new();
  let gate = core.gate();
  let r = resident(0);
  core.enroll(r);

  let (resumed_tx, resumed_rx) = mpsc::channel();
  let core_res = Arc::clone(&core);
  let gate_res = gate.clone();
  let h_res = thread::spawn(move || {
    core_res.parked(r);
    gate_res.wait();
    let _ = resumed_tx.send(());
    core_res.ended(r);
  });
  core.activate(r);

  // A non-resident thread waiting on the same gate also blocks until open.
  let (other_tx, other_rx) = mpsc::channel();
  let gate_other = gate.clone();
  let h_other = thread::spawn(move || {
    gate_other.wait();
    let _ = other_tx.send(());
  });

  // Step 1 runs r into `gate.wait()`, releasing the stepper.
  let (wakes, task_waker) = Counter::waker();
  assert!(step_timed(&core, task_waker.clone(), move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  }));

  // While the gate is closed, step sees no runnable residents.
  assert!(!step_timed(&core, task_waker.clone(), |ready| {
    panic!("gated resident must appear parked: {ready:?}");
  }));
  assert!(resumed_rx.try_recv().is_err());

  // Opening the gate unblocks the non-resident thread and wakes the stepper task for r.
  let before = wakes.wakes();
  gate.open();
  assert_eq!(wakes.wakes(), before + 1);
  assert_eq!(other_rx.recv_timeout(LIMIT), Ok(()));
  h_other.join().expect("non-resident thread joined");

  // Resident r still waits to be chosen by `step`, then resumes and ends.
  assert!(step_timed(&core, task_waker, move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  }));
  assert_eq!(resumed_rx.recv_timeout(LIMIT), Ok(()));
  h_res.join().expect("resident thread joined");
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_dropped_stepper_releases_every_resident() {
  let core = Core::new();
  let gate = core.gate();
  let r1 = resident(0);
  let r2 = resident(1);
  let r3 = resident(2);
  core.enroll(r1);
  core.enroll(r2);
  core.enroll(r3);

  let (r1_done_tx, r1_done_rx) = mpsc::channel();
  let core1 = Arc::clone(&core);
  let h1 = thread::spawn(move || {
    // Run turn 1, then park waiting for a second turn.
    core1.parked(r1);
    core1.parked(r1);
    let _ = r1_done_tx.send(());
    core1.ended(r1);
  });

  let (r2_done_tx, r2_done_rx) = mpsc::channel();
  let core2 = Arc::clone(&core);
  let gate2 = gate.clone();
  let h2 = thread::spawn(move || {
    core2.parked(r2);
    gate2.wait();
    let _ = r2_done_tx.send(());
    core2.ended(r2);
  });

  let (r3_parked_tx, r3_parked_rx) = mpsc::channel();
  let (r3_done_tx, r3_done_rx) = mpsc::channel();
  let core3 = Arc::clone(&core);
  let h3 = thread::spawn(move || {
    core3.parked(r3);
    // Park before release, then park a second time AFTER release to verify post-release plain wait.
    core3.parked(r3);
    let _ = r3_parked_tx.send(());
    core3.parked(r3);
    let _ = r3_done_tx.send(());
    core3.ended(r3);
  });
  core.activate(r1);
  core.activate(r2);
  core.activate(r3);

  // Drive all three to their waits (r1 parked, r2 at gate, r3 parked).
  for target in [r1, r2, r3] {
    assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
      assert!(ready.contains(&target));
      target
    }));
  }
  assert!(!step_timed(&core, Waker::noop().clone(), |ready| {
    panic!("all residents should be parked or gated: {ready:?}");
  }));

  // Release unblocks every waiting resident and opens every gate.
  core.release();
  assert_eq!(
    r1_done_rx.recv_timeout(LIMIT),
    Ok(()),
    "parked resident must unblock on release"
  );
  assert_eq!(
    r2_done_rx.recv_timeout(LIMIT),
    Ok(()),
    "gated resident must unblock on release"
  );
  assert_eq!(
    r3_parked_rx.recv_timeout(LIMIT),
    Ok(()),
    "r3 must exit its pre-release park on release"
  );
  // Post-release park waits on `runnable` and returns when woken.
  core.runnable(r3);
  assert_eq!(
    r3_done_rx.recv_timeout(LIMIT),
    Ok(()),
    "post-release park must return once runnable is called"
  );
  h1.join().expect("r1 joined");
  h2.join().expect("r2 joined");
  h3.join().expect("r3 joined");
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_wake_at_a_gate_keeps_the_resident_there() {
  let core = Core::new();
  let gate = core.gate();
  let r = resident(0);
  core.enroll(r);

  let (done_tx, done_rx) = mpsc::channel();
  let core_res = Arc::clone(&core);
  let gate_res = gate.clone();
  let handle = thread::spawn(move || {
    core_res.parked(r);
    gate_res.wait();
    // After leaving the gate, park once more; the wake that arrived at the gate must be kept.
    core_res.parked(r);
    let _ = done_tx.send(());
    core_res.ended(r);
  });
  core.activate(r);

  // Step 1 puts r at the gate.
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  }));

  // Wake arrives while r is at the gate: r must stay at the gate and never be chosen.
  core.runnable(r);
  assert!(!step_timed(&core, Waker::noop().clone(), |ready| {
    ready[0]
  }));

  // Once the gate opens, r runs to its next park and remains runnable because of the earlier wake.
  gate.open();
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  }));
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  }));
  assert_eq!(done_rx.recv_timeout(LIMIT), Ok(()));
  handle.join().expect("resident thread joined");
}

#[test]
#[cfg_attr(miri, ignore)]
fn an_unstarted_resident_is_never_chosen() {
  // Arm 1: thread creation failed before activation; `ended` removes the `Starting` registration.
  let core = Core::new();
  let r = resident(0);
  core.enroll(r);
  core.ended(r);
  assert_eq!(core.row_count(), 0);
  assert!(!step_timed(&core, Waker::noop().clone(), |ready| {
    ready[0]
  }));

  // Arm 2: activated resident ended before its first poll; `ended` removes the `Runnable` row.
  let core = Core::new();
  let r = resident(1);
  core.enroll(r);
  core.activate(r);
  core.ended(r);
  assert_eq!(core.row_count(), 0);
  assert!(!step_timed(&core, Waker::noop().clone(), |ready| {
    ready[0]
  }));
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_wake_between_gate_open_and_reselection_is_kept() {
  let core = Core::new();
  let gate = core.gate();
  let r = resident(0);
  core.enroll(r);

  let (done_tx, done_rx) = mpsc::channel();
  let core_res = Arc::clone(&core);
  let gate_res = gate.clone();
  let handle = thread::spawn(move || {
    core_res.parked(r);
    gate_res.wait();
    // Resuming from the gate continues the existing poll; parking afterwards must keep the wake
    // that arrived after `gate.open()` and before reselection.
    core_res.parked(r);
    let _ = done_tx.send(());
    core_res.ended(r);
  });
  core.activate(r);

  // Step 1 puts `r` at the gate.
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  }));

  // Open the gate, then deliver a wake BEFORE reselecting `r`.
  gate.open();
  core.runnable(r);

  // Step 2 resumes `r` from the gate through its poll to `parked(r)`.
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  }));

  // Step 3 must still find `r` runnable from the wake preserved across gate resumption.
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r]);
    ready[0]
  }));
  assert_eq!(done_rx.recv_timeout(LIMIT), Ok(()));
  handle.join().expect("resident thread joined");
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_selector_may_reenter_core_without_deadlocking() {
  // Arm 1: selector opens a gate and wakes the gated resident while choosing another resident.
  {
    let core = Core::new();
    let gate = core.gate();
    let r0 = resident(0);
    let r1 = resident(1);
    core.enroll(r0);

    let (done0_tx, done0_rx) = mpsc::channel();
    let core0 = Arc::clone(&core);
    let gate0 = gate.clone();
    let h0 = thread::spawn(move || {
      core0.parked(r0);
      gate0.wait();
      core0.parked(r0);
      let _ = done0_tx.send(());
      core0.ended(r0);
    });
    core.activate(r0);

    assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
      assert_eq!(ready, [r0]);
      ready[0]
    }));

    core.enroll(r1);
    let (done1_tx, done1_rx) = mpsc::channel();
    let core1 = Arc::clone(&core);
    let h1 = thread::spawn(move || {
      core1.parked(r1);
      let _ = done1_tx.send(());
      core1.ended(r1);
    });
    core.activate(r1);

    let core_sel = Arc::clone(&core);
    let gate_sel = gate.clone();
    assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
      assert_eq!(ready, [r1]);
      gate_sel.open();
      core_sel.runnable(r0);
      ready[0]
    }));
    assert_eq!(done1_rx.recv_timeout(LIMIT), Ok(()));

    // `r0` must now run twice (gate resume + preserved wake) to finish.
    assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
      assert_eq!(ready, [r0]);
      ready[0]
    }));
    assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
      assert_eq!(ready, [r0]);
      ready[0]
    }));
    assert_eq!(done0_rx.recv_timeout(LIMIT), Ok(()));
    h0.join().expect("r0 joined");
    h1.join().expect("r1 joined");
  }

  // Arm 2: selector holds the only runnable resident -> step returns false and registers waker,
  // which `let_run` wakes cleanly.
  {
    let core = Core::new();
    let r = resident(0);
    core.enroll(r);
    core.activate(r);
    let (wakes, task_waker) = Counter::waker();
    let core_sel = Arc::clone(&core);
    assert!(!step_timed(&core, task_waker, move |ready| {
      assert_eq!(ready, [r]);
      core_sel.hold(r);
      ready[0]
    }));
    assert_eq!(wakes.wakes(), 0);
    core.let_run(r);
    assert_eq!(wakes.wakes(), 1);
    core.ended(r);
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn release_after_selection_before_first_park_unblocks_resident() {
  let core = Core::new();
  let r = resident(0);
  core.enroll(r);
  core.activate(r);

  // Select `r` as `Running` BEFORE its thread even reaches its first `parked`.
  let core_step = Arc::clone(&core);
  let step_handle = thread::spawn(move || core_step.step(Waker::noop(), |ready| ready[0]));
  while !core.is_running(r) {
    thread::yield_now();
  }

  // Release while `r` is `Running` with `started == false`, then join the step thread.
  core.release();
  assert!(step_handle.join().expect("step thread joined"));

  // Start `r`'s thread with NO subsequent `runnable(r)`: it must not strand on its first `parked`.
  let (done_tx, done_rx) = mpsc::channel();
  let core_res = Arc::clone(&core);
  let handle = thread::spawn(move || {
    core_res.parked(r);
    let _ = done_tx.send(());
    core_res.ended(r);
  });
  assert_eq!(
    done_rx.recv_timeout(LIMIT),
    Ok(()),
    "resident selected before release must not strand on its first park"
  );
  handle.join().expect("resident thread joined");
}

#[test]
#[cfg_attr(miri, ignore)]
fn migrated_turn_preserves_gate_ownership_for_home_thread() {
  let core = Core::new();
  let gate = core.gate();
  let r0 = resident(0);
  let r1 = resident(1);
  core.enroll(r0);
  core.enroll(r1);

  let (done0_tx, done0_rx) = mpsc::channel();
  let core0 = Arc::clone(&core);
  let gate0 = gate.clone();
  let h0 = thread::spawn(move || {
    // Home thread A claims first turn for `r0`.
    core0.parked(r0);
    // Delegate a park/resume to scoped helper thread B, then join B.
    thread::scope(|scope| {
      let core_helper = Arc::clone(&core0);
      scope.spawn(move || {
        core_helper.parked(r0);
      });
    });
    // Back on home thread A without another `parked`: waiting at `gate` must still surrender
    // `r0`'s run token so `r1` can run and open `gate`.
    gate0.wait();
    let _ = done0_tx.send(());
    core0.ended(r0);
  });

  let (done1_tx, done1_rx) = mpsc::channel();
  let core1 = Arc::clone(&core);
  let gate1 = gate.clone();
  let h1 = thread::spawn(move || {
    core1.parked(r1);
    gate1.open();
    let _ = done1_tx.send(());
    core1.ended(r1);
  });
  core.activate(r0);
  core.activate(r1);

  // Step 1: A spawns B; B parks `r0`.
  assert!(step_timed(&core, Waker::noop().clone(), move |_| r0));
  // Wake `r0` and step 2: B resumes and exits, A resumes from join and waits at `gate`.
  core.runnable(r0);
  assert!(step_timed(&core, Waker::noop().clone(), move |_| r0));
  // Step 3: `r1` runs, opens `gate`, and ends.
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r1]);
    ready[0]
  }));
  assert_eq!(done1_rx.recv_timeout(LIMIT), Ok(()));
  // Step 4: A resumes from `gate` and ends.
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r0]);
    ready[0]
  }));
  assert_eq!(done0_rx.recv_timeout(LIMIT), Ok(()));
  h0.join().expect("r0 joined");
  h1.join().expect("r1 joined");
}

#[test]
#[cfg_attr(miri, ignore)]
fn ended_residents_do_not_accumulate_rows() {
  let core = Core::new();
  for g in 0..128_u64 {
    let member = Member::new(MemberIndex::new(0), Generation::new(g));
    core.enroll(member);
    core.ended(member);
    // Late wakes after `ended` must remain harmless no-ops.
    core.runnable(member);
  }
  assert_eq!(core.row_count(), 0);
  assert!(!step_timed(&core, Waker::noop().clone(), |ready| {
    ready[0]
  }));
}

#[test]
#[cfg_attr(miri, ignore)]
fn delegated_helper_gate_before_first_park_and_unrelated_wait_after_handback() {
  let core = Core::new();
  let gate_first = core.gate();
  let gate_home = core.gate();
  let gate_unrelated = core.gate();
  let r0 = resident(0);
  let r1 = resident(1);
  let r2 = resident(2);
  core.enroll(r0);
  core.enroll(r1);
  core.enroll(r2);

  // Persistent helper thread B: runs a delegated turn, hands back, and stays alive to perform an
  // unrelated gate wait while home thread A is still executing `r0`.
  let (start_b_tx, start_b_rx) = mpsc::channel();
  let (handback_tx, handback_rx) = mpsc::channel();
  let (b_waiting_tx, b_waiting_rx) = mpsc::channel();
  let (b_done_tx, b_done_rx) = mpsc::channel();
  let core_b = Arc::clone(&core);
  let gate_first_b = gate_first.clone();
  let gate_unrelated_b = gate_unrelated.clone();
  let hb = thread::spawn(move || {
    start_b_rx.recv().expect("start helper");
    {
      let _lease = core_b.delegate(r0);
      // First-use gate wait BEFORE B has ever called `parked(r0)`.
      gate_first_b.wait();
      // Then park and resume via `parked(r0)` before dropping `_lease`.
      core_b.parked(r0);
    }
    // Handback complete: notify A and immediately perform an unrelated gate wait on still-live B.
    let _ = handback_tx.send(());
    let _ = b_waiting_tx.send(());
    gate_unrelated_b.wait();
    let _ = b_done_tx.send(());
  });

  let (done0_tx, done0_rx) = mpsc::channel();
  let core0 = Arc::clone(&core);
  let gate_home0 = gate_home.clone();
  let h0 = thread::spawn(move || {
    core0.parked(r0);
    let _ = start_b_tx.send(());
    handback_rx.recv().expect("helper handed back");
    b_waiting_rx.recv().expect("helper entered unrelated wait");
    // Give B a chance to enter `gate_unrelated.wait()`; `r0` must remain `Running` until A itself
    // calls `gate_home.wait()`.
    thread::yield_now();
    assert!(
      core0.is_running(r0),
      "former helper's unrelated gate wait must not release running resident"
    );
    gate_home0.wait();
    let _ = done0_tx.send(());
    core0.ended(r0);
  });

  let core1 = Arc::clone(&core);
  let gate_first1 = gate_first.clone();
  let h1 = thread::spawn(move || {
    core1.parked(r1);
    gate_first1.open();
    core1.ended(r1);
  });

  let core2 = Arc::clone(&core);
  let gate_home2 = gate_home.clone();
  let h2 = thread::spawn(move || {
    core2.parked(r2);
    gate_home2.open();
    core2.ended(r2);
  });
  core.activate(r0);
  core.activate(r1);
  core.activate(r2);

  // Step 1: A hands off to B; B takes delegation and waits at `gate_first` before its first park.
  assert!(step_timed(&core, Waker::noop().clone(), move |_| r0));
  // Step 2: `r1` opens `gate_first` and ends.
  assert!(step_timed(&core, Waker::noop().clone(), move |_| r1));
  // Step 3: B resumes from `gate_first` and parks via `parked(r0)`.
  assert!(step_timed(&core, Waker::noop().clone(), move |_| r0));
  // Step 4: wake `r0`; B resumes, drops delegation, waits on `gate_unrelated`; A runs and waits on
  // `gate_home`.
  core.runnable(r0);
  assert!(step_timed(&core, Waker::noop().clone(), move |_| r0));
  // Step 5: `r2` opens `gate_home` and ends.
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r2]);
    ready[0]
  }));
  // Step 6: A resumes from `gate_home` and ends `r0`.
  assert!(step_timed(&core, Waker::noop().clone(), move |ready| {
    assert_eq!(ready, [r0]);
    ready[0]
  }));
  assert_eq!(done0_rx.recv_timeout(LIMIT), Ok(()));

  // Unblock still-live former helper B.
  gate_unrelated.open();
  assert_eq!(b_done_rx.recv_timeout(LIMIT), Ok(()));
  h0.join().expect("r0 joined");
  h1.join().expect("r1 joined");
  h2.join().expect("r2 joined");
  hb.join().expect("helper joined");
}

#[test]
#[cfg_attr(miri, ignore)]
fn dropped_gates_do_not_accumulate_registry_entries() {
  let core = Core::new();
  {
    let g1 = core.gate();
    let g2 = g1.clone();
    assert_eq!(core.gate_count(), 1);
    g1.open();
    drop(g1);
    // Surviving clone keeps open state in the registry until dropped.
    assert_eq!(core.gate_count(), 1);
    g2.wait();
  }
  assert_eq!(core.gate_count(), 0);

  for _ in 0..128 {
    let g = core.gate();
    g.open();
  }
  assert_eq!(core.gate_count(), 0);
}

/// A scheduler waker that drives [`Core::step`] synchronously inline inside `wake`.
struct InlineStep {
  core: Arc<Core>,
  stepped: Arc<AtomicUsize>,
}

impl Wake for InlineStep {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    while self.core.step(Waker::noop(), |ready| ready[0]) {
      self.stepped.fetch_add(1, Ordering::SeqCst);
    }
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn inline_stepper_waker_does_not_deadlock_during_enrollment() {
  // Arm 1: an idle `Core::step` stores an inline waker that drives `Core::step` synchronously on
  // `wake()`. Enrolling before spawning leaves the row ineligible and does not wake; activating
  // after spawning wakes the inline scheduler, which steps the already-started resident cleanly.
  {
    let core = Core::new();
    let stepped = Arc::new(AtomicUsize::new(0));
    let inline_waker = Waker::from(Arc::new(InlineStep {
      core: Arc::clone(&core),
      stepped: Arc::clone(&stepped),
    }));
    assert!(!core.step(&inline_waker, |ready| ready[0]));

    let r = resident(0);
    let (ran_tx, ran_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let core_spawner = Arc::clone(&core);
    let stepped_spawner = Arc::clone(&stepped);
    let spawner = thread::spawn(move || {
      core_spawner.enroll(r);
      assert_eq!(
        stepped_spawner.load(Ordering::SeqCst),
        0,
        "enroll must not wake an inline scheduler before the thread starts"
      );
      assert_eq!(core_spawner.row_count(), 1);
      let core_res = Arc::clone(&core_spawner);
      let handle = thread::spawn(move || {
        core_res.parked(r);
        let _ = ran_tx.send(());
        core_res.ended(r);
      });
      core_spawner.activate(r);
      handle.join().expect("resident thread joined");
      let _ = done_tx.send(());
    });
    if done_rx.recv_timeout(LIMIT).is_err() {
      core.release();
      panic!("inline stepper waker deadlocked during enrollment/activation");
    }
    spawner.join().expect("spawner thread joined");
    assert_eq!(ran_rx.recv_timeout(LIMIT), Ok(()));
    assert_eq!(stepped.load(Ordering::SeqCst), 1);
    assert_eq!(core.row_count(), 0);
  }

  // Arm 2: failed thread creation removes the `Starting` registration without disturbing the
  // stored inline waker, which still fires when a subsequent resident activates.
  {
    let core = Core::new();
    let stepped = Arc::new(AtomicUsize::new(0));
    let inline_waker = Waker::from(Arc::new(InlineStep {
      core: Arc::clone(&core),
      stepped: Arc::clone(&stepped),
    }));
    assert!(!core.step(&inline_waker, |ready| ready[0]));

    let failed = resident(0);
    core.enroll(failed);
    core.ended(failed);
    assert_eq!(stepped.load(Ordering::SeqCst), 0);
    assert_eq!(core.row_count(), 0);

    let r = resident(1);
    let (ran_tx, ran_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let core_spawner = Arc::clone(&core);
    let spawner = thread::spawn(move || {
      core_spawner.enroll(r);
      let core_res = Arc::clone(&core_spawner);
      let handle = thread::spawn(move || {
        core_res.parked(r);
        let _ = ran_tx.send(());
        core_res.ended(r);
      });
      core_spawner.activate(r);
      handle.join().expect("resident thread joined");
      let _ = done_tx.send(());
    });
    if done_rx.recv_timeout(LIMIT).is_err() {
      core.release();
      panic!("inline stepper waker did not run subsequent resident");
    }
    spawner.join().expect("spawner thread joined");
    assert_eq!(ran_rx.recv_timeout(LIMIT), Ok(()));
    assert_eq!(stepped.load(Ordering::SeqCst), 1);
    assert_eq!(core.row_count(), 0);
  }

  // Arm 3: `release()` while a spawned resident is still in `Starting` unblocks its first park and
  // leaves its subsequent post-release park waiting for an explicit wake.
  {
    let core = Core::new();
    let r = resident(0);
    core.enroll(r);
    let (first_tx, first_rx) = mpsc::channel();
    let (second_tx, second_rx) = mpsc::channel();
    let core_res = Arc::clone(&core);
    let handle = thread::spawn(move || {
      core_res.parked(r);
      let _ = first_tx.send(());
      core_res.parked(r);
      let _ = second_tx.send(());
      core_res.ended(r);
    });
    core.release();
    assert_eq!(first_rx.recv_timeout(LIMIT), Ok(()));
    assert!(second_rx.try_recv().is_err());
    core.activate(r);
    core.runnable(r);
    assert_eq!(second_rx.recv_timeout(LIMIT), Ok(()));
    handle.join().expect("resident thread joined");
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn a_resident_that_hands_its_turn_over_keeps_its_wake() {
  let core = Core::new();
  let r = resident(0);
  core.enroll(r);
  let member = MemberWaker::stepped(Arc::clone(&core) as Arc<dyn Stepping>, r);
  // A generation's words are born with the woken mark set.
  member.run().wake();
  let waker = Waker::from(Arc::clone(&member));

  let (at_tx, at_rx) = mpsc::channel();
  let handle = thread::spawn(move || {
    park(&member);
    // A wake lands inside this poll, and then the resident hands its turn over.
    waker.wake_by_ref();
    member.hand_over();
    let _ = at_tx.send("handed over");
    park(&member);
    let _ = at_tx.send("woken");
    member.ended();
  });
  core.activate(r);
  let step = || {
    step_timed(&core, Waker::noop().clone(), move |ready| {
      assert_eq!(ready, [r]);
      ready[0]
    })
  };

  assert!(step());
  assert!(at_rx.try_recv().is_err(), "the hand-over ends the step");
  assert!(step(), "a resident that handed over is still able to run");
  assert_eq!(at_rx.recv_timeout(LIMIT), Ok("handed over"));
  let kept = step();
  if !kept {
    core.release();
  }
  assert!(kept, "the wake that came before the hand-over is not lost");
  assert_eq!(at_rx.recv_timeout(LIMIT), Ok("woken"));
  handle.join().expect("resident thread joined cleanly");
}
