use core::{convert::Infallible, num::NonZeroUsize, time::Duration};
use std::sync::{
  Arc, Condvar, Mutex,
  atomic::{AtomicUsize, Ordering},
};

use agnostic_lite::tokio::TokioRuntime;
use fairlane::PerLane;

use crate::{
  Build, Claim, Deadline, Fault, Limit, Machine, Member, Outcome, Parts, Priority, Shutdown,
  TeamOptions, Turn, Unbuilt, Width, Work,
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

struct Gate {
  state: Mutex<(bool, bool)>,
  changed: Condvar,
  settled: AtomicUsize,
}

impl Gate {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      state: Mutex::new((false, false)),
      changed: Condvar::new(),
      settled: AtomicUsize::new(0),
    })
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
  held_once: bool,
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
    if !self.held_once {
      self.held_once = true;
      self.gate.enter_and_wait();
    }
    for at in 0..turn.items().len() {
      let _ = turn.answer(at, ());
    }
    Ok(())
  }
}

struct Factory(Arc<Gate>);

impl Build for Factory {
  type State = Body;
  type Error = &'static str;

  fn build(&self, _member: Member) -> Result<Body, Unbuilt<&'static str>> {
    Ok(Body {
      gate: Arc::clone(&self.0),
      held_once: false,
    })
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn open_streams_of_a_thousand_streams_takes_one_lock() {
  let gate = Gate::new();
  runtime().block_on(async {
    let team = TeamOptions::new(
      "cost",
      Width::Fixed(nz(1)),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(50));
    let options = keyed::Options::new(team, PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(8)))
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");
    let parts = Parts::new(Factory(Arc::clone(&gate)), (), ());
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
