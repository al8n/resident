use core::{convert::Infallible, num::NonZeroUsize, time::Duration};
use std::sync::{
  Arc, Condvar, Mutex,
  atomic::{AtomicUsize, Ordering},
};

use agnostic_lite::tokio::TokioRuntime;
use fairlane::PerLane;

use crate::{
  Activity, Build, Claim, Deadline, Fault, Limit, Machine, Member, Outcome, Parts, Priority,
  Shutdown, Team, TeamOptions, Turn, Unbuilt, Width, Work,
  keyed::{self, Address, Movable, Partitioner, Pull},
  sync::locks_taken,
};

fn nz(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).expect("non-zero count")
}

fn runtime() -> tokio::runtime::Runtime {
  tokio::runtime::Builder::new_multi_thread()
    .worker_threads(2)
    .enable_time()
    .build()
    .expect("tokio runtime")
}

fn keyed_options(depth: usize, sample_period: Duration) -> keyed::Resolved<Priority> {
  let team = TeamOptions::new(
    "cost",
    Width::Fixed(nz(1)),
    Limit::Unlimited,
    Limit::Unlimited,
  )
  .with_sample_period(sample_period);
  keyed::Options::new(
    team,
    PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(depth)),
  )
  .resolve(&Machine::with_cores(NonZeroUsize::MIN))
  .expect("options resolve")
}

struct Gate {
  state: Mutex<(bool, bool)>,
  changed: Condvar,
  settled: AtomicUsize,
  marks: Mutex<Vec<(u64, u64, usize)>>,
}

impl Gate {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      state: Mutex::new((false, false)),
      changed: Condvar::new(),
      settled: AtomicUsize::new(0),
      marks: Mutex::new(Vec::new()),
    })
  }

  fn reset_hold(&self) {
    let mut state = self.state.lock().unwrap();
    state.0 = false;
    state.1 = false;
  }

  fn enter_and_wait(&self) {
    let mut state = self.state.lock().unwrap();
    state.0 = true;
    self.changed.notify_all();
    while !state.1 {
      state = self.changed.wait(state).unwrap();
    }
  }

  fn wait_entered(&self) {
    let mut state = self.state.lock().unwrap();
    while !state.0 {
      state = self.changed.wait(state).unwrap();
    }
  }

  fn open(&self) {
    let mut state = self.state.lock().unwrap();
    state.1 = true;
    self.changed.notify_all();
  }

  fn wait_settled(&self, want: usize) {
    while self.settled.load(Ordering::SeqCst) < want {
      std::thread::sleep(Duration::from_millis(1));
    }
  }
}

struct Ticket(Arc<Gate>);

impl Claim for Ticket {
  type Answer = ();
  type Fault = &'static str;
  type Origin = u64;

  fn origin(&self) -> u64 {
    7
  }

  fn is_withdrawn(&self) -> bool {
    false
  }

  fn settle(self, _outcome: Outcome<(), &'static str>) {
    self.0.settled.fetch_add(1, Ordering::SeqCst);
  }
}

struct Body {
  gate: Arc<Gate>,
  hold_at: Arc<AtomicUsize>,
  calls: usize,
  marks: Vec<(u64, u64, usize)>,
}

impl Drop for Body {
  fn drop(&mut self) {
    self.gate.marks.lock().unwrap().append(&mut self.marks);
  }
}

impl Work for Body {
  type Item = u64;
  type Output = Infallible;
  type Answer = ();
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _stream: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<&'static str>> {
    let begins = locks_taken();
    let call = self.calls;
    self.calls += 1;
    if call == self.hold_at.load(Ordering::SeqCst) {
      self.gate.enter_and_wait();
    }
    let items = turn.items().len();
    for at in 0..items {
      let _ = turn.answer(at, ());
    }
    self.marks.push((begins, locks_taken(), items));
    Ok(())
  }
}

struct Factory {
  gate: Arc<Gate>,
  hold_at: Arc<AtomicUsize>,
}

impl Build for Factory {
  type State = Body;
  type Error = &'static str;

  fn build(&self, _member: Member) -> Result<Body, Unbuilt<&'static str>> {
    Ok(Body {
      gate: Arc::clone(&self.gate),
      hold_at: Arc::clone(&self.hold_at),
      calls: 0,
      marks: Vec::with_capacity(2048),
    })
  }
}

fn wait_idle(team: &Team) {
  let deadline = std::time::Instant::now() + Duration::from_secs(5);
  while std::time::Instant::now() < deadline {
    let snap = team.snapshot();
    if let Some(member) = snap.members().first()
      && member.activity() == Activity::Idle
      && member.since() >= Duration::from_millis(5)
    {
      return;
    }
    std::thread::sleep(Duration::from_millis(2));
  }
  panic!("member did not settle into Activity::Idle within timeout");
}

#[test]
#[cfg_attr(miri, ignore)]
fn open_streams_of_a_thousand_streams_takes_one_lock() {
  let gate = Gate::new();
  let hold_at = Arc::new(AtomicUsize::new(0));
  runtime().block_on(async {
    let options = keyed_options(8, Duration::from_millis(50));
    let parts = Parts::new(
      Factory {
        gate: Arc::clone(&gate),
        hold_at: Arc::clone(&hold_at),
      },
      (),
      (),
    );
    let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      options,
      Partitioner::new(),
      parts,
    )
    .await
    .expect("keyed team")
    .into_parts();

    for key in 0..1_000u64 {
      let permit = producer
        .reserve(&Address::new(key), Priority::Batch)
        .await
        .expect("room");
      permit
        .send(key, Ticket(Arc::clone(&gate)))
        .map_err(|_| ())
        .expect("sent");
      if key == 0 {
        gate.wait_entered();
      }
    }

    let before = locks_taken();
    let open = producer.open_streams();
    let locks = locks_taken() - before;
    assert_eq!(open, 1_000);
    assert_eq!(locks, 1);

    gate.open();
    gate.wait_settled(1_000);
    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn keyed_send_to_listed_or_active_stream_takes_three_locks() {
  let gate = Gate::new();
  let hold_at = Arc::new(AtomicUsize::new(0));
  runtime().block_on(async {
    let options = keyed_options(16, Duration::from_millis(50));
    let parts = Parts::new(
      Factory {
        gate: Arc::clone(&gate),
        hold_at: Arc::clone(&hold_at),
      },
      (),
      (),
    );
    let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      options,
      Partitioner::new(),
      parts,
    )
    .await
    .expect("keyed team")
    .into_parts();

    // Hold member on stream 0 (active / at work).
    let p0 = producer
      .reserve(&Address::new(0), Priority::Batch)
      .await
      .expect("room");
    p0.send(0, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");
    gate.wait_entered();

    // Open stream 1 (now listed in the team's lists while member is held on stream 0).
    let p1 = producer
      .reserve(&Address::new(1), Priority::Batch)
      .await
      .expect("room");
    p1.send(1, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");

    // Send to listed stream 1: 3 locks (table 1, words 2).
    let before_listed = locks_taken();
    let p1b = producer
      .reserve(&Address::new(1), Priority::Batch)
      .await
      .expect("room");
    p1b
      .send(2, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");
    assert_eq!(locks_taken() - before_listed, 3);

    // Send to active (at work) stream 0: 3 locks (table 1, words 2).
    let before_active = locks_taken();
    let p0b = producer
      .reserve(&Address::new(0), Priority::Batch)
      .await
      .expect("room");
    p0b
      .send(3, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");
    assert_eq!(locks_taken() - before_active, 3);

    gate.open();
    gate.wait_settled(4);
    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn keyed_send_to_idle_stream_takes_four_or_five_locks() {
  let gate = Gate::new();
  let hold_at = Arc::new(AtomicUsize::new(1));
  runtime().block_on(async {
    let options = keyed_options(16, Duration::from_millis(5));
    let parts = Parts::new(
      Factory {
        gate: Arc::clone(&gate),
        hold_at: Arc::clone(&hold_at),
      },
      (),
      (),
    );
    let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      options,
      Partitioner::new(),
      parts,
    )
    .await
    .expect("keyed team")
    .into_parts();

    // Open and drain stream 1 so it remains open and idle.
    let p1 = producer
      .reserve(&Address::new(1), Priority::Batch)
      .await
      .expect("room");
    p1.send(1, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");
    gate.wait_settled(1);
    wait_idle(&team);

    // Occupy the member on stream 0 (call #1 holds at gate), then send to idle stream 1: 4 locks.
    let p0 = producer
      .reserve(&Address::new(0), Priority::Batch)
      .await
      .expect("room");
    p0.send(0, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");
    gate.wait_entered();

    let before_busy = locks_taken();
    let p1_busy = producer
      .reserve(&Address::new(1), Priority::Batch)
      .await
      .expect("room");
    p1_busy
      .send(2, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");
    assert_eq!(locks_taken() - before_busy, 4);

    // Release and wait until all streams are idle and the member is parked waiting.
    hold_at.store(usize::MAX, Ordering::SeqCst);
    gate.open();
    gate.wait_settled(3);
    wait_idle(&team);

    // Send to idle stream 1 while member waits: 5 locks (4 + park wake).
    let before_waiting = locks_taken();
    let p1_wait = producer
      .reserve(&Address::new(1), Priority::Batch)
      .await
      .expect("room");
    p1_wait
      .send(3, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");
    assert_eq!(locks_taken() - before_waiting, 5);

    gate.wait_settled(4);
    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn keyed_send_that_opens_a_stream_takes_four_or_five_locks() {
  let gate = Gate::new();
  let hold_at = Arc::new(AtomicUsize::new(0));
  runtime().block_on(async {
    let options = keyed_options(16, Duration::from_millis(5));
    let parts = Parts::new(
      Factory {
        gate: Arc::clone(&gate),
        hold_at: Arc::clone(&hold_at),
      },
      (),
      (),
    );
    let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
      TokioRuntime,
      options,
      Partitioner::new(),
      parts,
    )
    .await
    .expect("keyed team")
    .into_parts();

    // Member is waiting: opening stream 0 wakes it -> 5 locks.
    wait_idle(&team);
    let before_waiting = locks_taken();
    let p0 = producer
      .reserve(&Address::new(0), Priority::Batch)
      .await
      .expect("room");
    p0.send(0, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");
    assert_eq!(locks_taken() - before_waiting, 5);

    // Member is now held inside `work` on stream 0: opening stream 1 wakes nobody -> 4 locks.
    gate.wait_entered();
    let before_busy = locks_taken();
    let p1 = producer
      .reserve(&Address::new(1), Priority::Batch)
      .await
      .expect("room");
    p1.send(1, Ticket(Arc::clone(&gate)))
      .map_err(|_| ())
      .expect("sent");
    assert_eq!(locks_taken() - before_busy, 4);

    gate.reset_hold();
    gate.open();
    gate.wait_settled(2);
    drop(producer);
    let _ = team
      .shutdown(Shutdown::Graceful(Deadline::unlimited()))
      .await;
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn keyed_turn_lock_count_matches_twenty_three_or_twenty_four() {
  // Same stream already owned by its member: 23 locks per turn (9 turn + 14 item).
  {
    let gate = Gate::new();
    let hold_at = Arc::new(AtomicUsize::new(0));
    runtime().block_on(async {
      let options = keyed_options(64, Duration::from_millis(50));
      let parts = Parts::new(
        Factory {
          gate: Arc::clone(&gate),
          hold_at: Arc::clone(&hold_at),
        },
        (),
        (),
      );
      let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
        TokioRuntime,
        options,
        Partitioner::new(),
        parts,
      )
      .await
      .expect("keyed team")
      .into_parts();

      for item in 0..12u64 {
        let permit = producer
          .reserve(&Address::new(0), Priority::Batch)
          .await
          .expect("room");
        permit
          .send(item, Ticket(Arc::clone(&gate)))
          .map_err(|_| ())
          .expect("sent");
        if item == 0 {
          gate.wait_entered();
        }
      }
      gate.open();
      gate.wait_settled(12);
      drop(producer);
      let _ = team
        .shutdown(Shutdown::Graceful(Deadline::unlimited()))
        .await;
    });
    let marks = gate.marks.lock().unwrap();
    assert_eq!(marks.len(), 12);
    for pair in marks[1..].windows(2) {
      let whole = pair[1].0 - pair[0].0;
      let inside = pair[0].1 - pair[0].0;
      assert_eq!(whole, 23, "existing stream keyed turn locks");
      assert_eq!(inside, 10, "keyed turn answer locks");
    }
  }

  // Distinct streams new to the member: 24 locks per turn (10 turn + 14 item).
  {
    let gate = Gate::new();
    let hold_at = Arc::new(AtomicUsize::new(0));
    runtime().block_on(async {
      let options = keyed_options(8, Duration::from_millis(50));
      let parts = Parts::new(
        Factory {
          gate: Arc::clone(&gate),
          hold_at: Arc::clone(&hold_at),
        },
        (),
        (),
      );
      let (team, producer) = keyed::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
        TokioRuntime,
        options,
        Partitioner::new(),
        parts,
      )
      .await
      .expect("keyed team")
      .into_parts();

      for key in 0..10u64 {
        let permit = producer
          .reserve(&Address::new(key), Priority::Batch)
          .await
          .expect("room");
        permit
          .send(key, Ticket(Arc::clone(&gate)))
          .map_err(|_| ())
          .expect("sent");
        if key == 0 {
          gate.wait_entered();
        }
      }
      gate.open();
      gate.wait_settled(10);
      drop(producer);
      let _ = team
        .shutdown(Shutdown::Graceful(Deadline::unlimited()))
        .await;
    });
    let marks = gate.marks.lock().unwrap();
    assert_eq!(marks.len(), 10);
    for pair in marks[1..].windows(2) {
      let whole = pair[1].0 - pair[0].0;
      let inside = pair[0].1 - pair[0].0;
      assert_eq!(whole, 24, "new-to-member stream keyed turn locks");
      assert_eq!(inside, 10, "keyed turn answer locks");
    }
  }
}
