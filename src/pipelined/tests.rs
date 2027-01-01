use std::sync::Arc as StdArc;

use futures_channel::oneshot;

use crate::{
  Member, Priority, Stopping, Team, Unanswered,
  entry::{Claimed, Kept},
  fixtures::{
    DropsWith, Ticket, keyed::KeyedStream, keyed::Parcel, keyed::PipelinedRig, keyed::Rig,
    keyed::Window, keyed::of, table::A, table::wake,
  },
  keyed::{Movable, producer::KeyedChannelView},
  pooled::PooledChannelView,
  quarantine::Quarantine,
  record::Record,
  sync::Arc,
  table::{Fates, open_from},
  team::ChannelSnapshot,
};

type Stream = KeyedStream<Movable, Window>;

fn made() -> DropsWith {
  DropsWith::new(|| {})
}

fn take(rig: &PipelinedRig<Movable>, stream: &Stream, me: Member) -> (u64, Kept<Parcel, Ticket>) {
  let ticket = stream.asked().expect("the stream asks");
  rig.table.lists.take_back_ask(stream.lane(), ticket);
  let (claimed, wakes) = stream.claim(me, ticket);
  wake(wakes);
  match claimed {
    Claimed::Again(ordinal, kept) => (ordinal, kept),
    Claimed::Take => {
      let (mut popped, mut caught) = (Default::default(), Vec::new());
      stream.queue().pop(&mut popped, &mut caught);
      let kept = open_from(stream, popped.pop().expect("what is counted is there"));
      let at = kept.1.first().expect("its guard knows its place");
      let (placed, wakes) = stream.taken(me, at);
      wake(wakes);
      assert!(placed);
      (at.ordinal, kept)
    }
    Claimed::Stale => panic!("the ticket is the stream's ask"),
  }
}

fn rest(
  stream: &Stream,
  me: Member,
  (ordinal, kept): (u64, Kept<Parcel, Ticket>),
  made: Option<DropsWith>,
) {
  let (left, wakes) = stream.rest(me, ordinal, kept, made.map(Ok));
  wake(wakes);
  assert!(left.is_none());
}

fn team_for(view: StdArc<dyn ChannelSnapshot>) -> Team {
  let (record, _input) = Record::new();
  let quarantine = Arc::new(Quarantine::new(8));
  let (_tx, rx) = oneshot::channel();
  Team::new(record, quarantine, rx, view)
}

#[test]
fn a_snapshot_counts_what_asks_and_what_is_prepared() {
  // Pipelined table with windows of two.
  let mut rig = PipelinedRig::<Movable>::ahead(2);

  // Stream a: one item prepared, one that waits again -> asks (1), prepared 1.
  let (stream_a, _) = rig.item(of(1), 10);
  let item_a0 = take(&rig, &stream_a, A);
  rest(&stream_a, A, item_a0, Some(made()));
  let _ = rig.item(of(1), 11);
  let item_a1 = take(&rig, &stream_a, A);
  rest(&stream_a, A, item_a1, None);

  // Stream b: two prepared, one counted (window full) -> does not ask (0), prepared 2.
  let (stream_b, _) = rig.item(of(2), 20);
  let item_b0 = take(&rig, &stream_b, A);
  rest(&stream_b, A, item_b0, Some(made()));
  let _ = rig.item(of(2), 21);
  let item_b1 = take(&rig, &stream_b, A);
  rest(&stream_b, A, item_b1, Some(made()));
  let _ = rig.item(of(2), 22);

  // Stream c: one counted -> asks (1), prepared 0.
  let _ = rig.item(of(3), 30);

  assert_eq!(rig.table.lists.asked().len(), 2);
  let readings = rig.table.readings();
  assert_eq!(readings.preparable, 2);
  assert_eq!(readings.prepared, 3);

  let piped_view: StdArc<dyn ChannelSnapshot> = StdArc::new(KeyedChannelView::<
    u8,
    u8,
    Parcel,
    Ticket,
    _,
    Priority,
    Window,
  >::new(StdArc::clone(&rig.table)));
  let piped_snap = team_for(piped_view).snapshot();
  assert_eq!(piped_snap.preparable(), 2);
  assert_eq!(piped_snap.prepared(), 3);

  // Close the streams so the window's items do not keep the stream handles in a ring.
  let mut caught = Vec::new();
  let ((), after) = rig.table.act(
    |streams| ((), streams.swept(Unanswered::Stopped(Stopping::Aborting))),
    Fates::Own,
    &mut caught,
  );
  after.let_go(&mut caught);
  rig.round();
  assert!(caught.is_empty());

  // Keyed team snapshot reads 0 and 0.
  let keyed_rig = Rig::<Movable>::with(None, 8);
  let _ = keyed_rig.item(of(1), 1);
  let keyed_view: StdArc<dyn ChannelSnapshot> =
    StdArc::new(
      KeyedChannelView::<u8, u8, Parcel, Ticket, _, Priority>::new(StdArc::clone(&keyed_rig.table)),
    );
  let keyed_snap = team_for(keyed_view).snapshot();
  assert_eq!(keyed_snap.preparable(), 0);
  assert_eq!(keyed_snap.prepared(), 0);

  // Pooled team snapshot reads 0 and 0.
  let pooled_view: StdArc<dyn ChannelSnapshot> =
    StdArc::new(PooledChannelView::<Parcel, Ticket, Priority>::empty());
  let pooled_snap = team_for(pooled_view).snapshot();
  assert_eq!(pooled_snap.preparable(), 0);
  assert_eq!(pooled_snap.prepared(), 0);
}

mod lock_counts {
  use core::{convert::Infallible, num::NonZeroUsize, time::Duration};
  use std::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicUsize, Ordering},
  };

  use agnostic_lite::tokio::TokioRuntime;
  use fairlane::PerLane;

  use crate::{
    Build, Claim, Deadline, Fault, Limit, Machine, Member, Outcome, Parts, Pipelined, Priority,
    Shutdown, TeamOptions, Unbuilt, Width,
    keyed::{Address, Movable, Partitioner, Pull},
    pipelined,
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
    marks: Vec<(u64, u64, usize)>,
  }

  impl Drop for Body {
    fn drop(&mut self) {
      self.gate.marks.lock().unwrap().append(&mut self.marks);
    }
  }

  impl Pipelined for Body {
    type Item = u64;
    type Output = Infallible;
    type Answer = ();
    type Fault = &'static str;
    type Stream = ();
    type Prepared = ();

    fn prepare(&mut self, _item: &u64) -> Result<(), Fault<&'static str>> {
      let begins = locks_taken();
      if self.marks.is_empty() {
        self.gate.enter_and_wait();
      }
      self.marks.push((begins, locks_taken(), 0));
      Ok(())
    }

    fn advance(
      &mut self,
      _stream: &mut (),
      _prepared: Result<(), &'static str>,
      turn: &mut pipelined::Turn<'_, Self>,
    ) -> Result<(), Fault<&'static str>> {
      let begins = locks_taken();
      let _ = turn.answer(());
      self.marks.push((begins, locks_taken(), 1));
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
        marks: Vec::with_capacity(256),
      })
    }
  }

  #[test]
  #[cfg_attr(miri, ignore)]
  fn pipelined_prepare_and_advance_turns_match_lock_counts() {
    let gate = Gate::new();
    runtime().block_on(async {
      let team = TeamOptions::new(
        "cost",
        Width::Fixed(nz(1)),
        Limit::Unlimited,
        Limit::Unlimited,
      )
      .with_sample_period(Duration::from_millis(50));
      let options =
        pipelined::Options::new(team, PerLane::<NonZeroUsize, Priority>::from_fn(|_| nz(64)))
          .resolve(&Machine::with_cores(NonZeroUsize::MIN))
          .expect("options resolve");
      let parts = Parts::new(Factory(Arc::clone(&gate)), (), ());
      let (team, producer) = pipelined::threads::<_, _, Ticket, _, _, _, u64, u64, Movable, Pull>(
        TokioRuntime,
        options,
        Partitioner::new(),
        parts,
      )
      .await
      .expect("pipelined team")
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
    assert_eq!(marks.len(), 24);
    let mut prepares = Vec::new();
    let mut advances = Vec::new();
    for pair in marks.windows(2) {
      let whole = pair[1].0 - pair[0].0;
      let inside = pair[0].1 - pair[0].0;
      match pair[0].2 {
        0 => {
          assert_eq!(inside, 0, "prepare takes no crate locks inside the call");
          prepares.push(whole);
        }
        1 => {
          assert_eq!(inside, 10, "advance answer takes 10 locks inside the call");
          advances.push(whole);
        }
        other => panic!("unexpected stage tag {other}"),
      }
    }
    assert_eq!(prepares.len(), 12);
    assert_eq!(advances.len(), 11);
    for (at, &locks) in prepares.iter().enumerate() {
      assert!(
        (15..=17).contains(&locks),
        "prepare[{at}] took {locks} locks, expected 15..=17 (all: {prepares:?})"
      );
    }
    for (at, &locks) in advances.iter().enumerate() {
      assert_eq!(
        locks, 24,
        "advance[{at}] took {locks} locks, expected 24 (all: {advances:?})"
      );
    }
  }
}
