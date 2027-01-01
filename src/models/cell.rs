//! A cell's protocol, between a member that takes its thing out for one poll and puts it back, and
//! a driver that passes the thing on and closes the cell.

use core::{
  future::Future,
  num::NonZeroUsize,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use fairlane::{DefaultPolicy, OwnedPermit, Quota, ReserveOwned, Sender, Single};
use loom::{
  sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread,
};

use super::{Bare, model};
use crate::{
  Claim, Downstream, DownstreamClosed, EmitError, Fate, Generation, Member, MemberIndex, Outcome,
  Parent, Stopping, Unanswered,
  after::Position,
  cell::{Back, DownstreamCell, LateMarks, Moved, ReceiverCell, Slot, Taken},
  claim::{Guarded, LateLends},
  driver::{Letting, OnDriver, Reach, TeamWords},
  fact::TurnKind,
  heartbeat::{Beat, Heartbeat, Standing},
  ledger::{Input as LedgerInput, Ledger},
  member::{DoorState, Downward, Filed, MemberDoors},
  park::{MemberWaker, park},
  record::Record,
  stop::StopSignal,
  sync::AtomicBool as SyncAtomicBool,
  work::{Doors, Emit},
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
          let _ = cell.put(clone, parked, &LateMarks::new());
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

/// A generation of the models' whose downstream is `D`, with the real cells, claims and words.
type Gen<D> = Reach<(), TicketCell, D>;

/// A generation of a thread member, with its cells empty.
fn generation<D>() -> Arc<Gen<D>> {
  Arc::new(Reach::new(
    Member::new(MemberIndex::new(0), Generation::new(0)),
    MemberWaker::thread(),
    Arc::new(()),
  ))
}

/// The reclaim of `reach` at an aborting stop, whole, as the driver makes it: its marks are told on
/// `driver`.
fn reclaim<D: Downstream<(), u8>>(reach: &Gen<D>, driver: &mut D, record: &Record) {
  let reclaimed = reach.reclaim(
    &Bare::new(),
    Some(Unanswered::Stopped(Stopping::Aborting)),
    &mut OnDriver::<_, _, u8>::new(
      Some(driver),
      TeamWords {
        flusher: Waker::noop(),
        record,
        lends: &LateLends::new(),
      },
      &mut Letting::default(),
      &mut Vec::new(),
    ),
  );
  assert_eq!(reclaimed.defect, None);
}

/// A downstream whose `settled` marks are logged.
#[derive(Clone)]
struct LogsMarks(Arc<Mutex<Vec<&'static str>>>);

impl Downstream<(), u8> for LogsMarks {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, ()>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, ()>, _: u8) -> Result<(), DownstreamClosed<u8>> {
    Ok(())
  }

  fn settled(&mut self, _: Parent<'_, ()>, _: Fate) {
    self.0.lock().unwrap().push("mark");
  }
}

/// The driver's real reclaim, against an act of the member's on its clone that names X.
#[test]
fn r22_a_mark_follows_the_act_in_flight() {
  model(|| {
    let x = Position::in_lane(0, 7);
    let log = Arc::new(Mutex::new(Vec::new()));
    let reach = generation::<LogsMarks>();
    assert!(
      reach
        .downstream()
        .fill(LogsMarks(Arc::clone(&log)), &mut Vec::new())
        .is_ok()
    );
    let count = Arc::new(AtomicUsize::new(0));
    let mut claim = Guarded::new(TicketCell {
      count: Arc::clone(&count),
      kind: Arc::new(AtomicUsize::new(CELL_UNSETTLED)),
    });
    claim.receive(Single, x.ordinal);
    assert!(reach.claims().lend(&mut vec![claim]).is_none());
    let (record, _input) = Record::new();

    let member = {
      let reach = Arc::clone(&reach);
      let log = Arc::clone(&log);
      thread::spawn(move || {
        let late = LateMarks::new();
        if let Taken::Held((clone, parked)) = reach.downstream().take(Some(x)) {
          log.lock().unwrap().push("act");
          // A mark that the driver left for this act joins the late marks as the clone comes back.
          if let Err(Back {
            mark: Moved::Late, ..
          }) = reach.downstream().put(clone, parked, &late)
          {
            log.lock().unwrap().push("mark");
          }
        }
      })
    };
    let driver = {
      let reach = Arc::clone(&reach);
      let mut own = LogsMarks(Arc::clone(&log));
      // X is settled: its mark waits for the act in flight, or is told at once.
      thread::spawn(move || reclaim(&reach, &mut own, &record))
    };

    member.join().unwrap();
    driver.join().unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    // X's mark is logged once, and after the act, where an act was logged.
    let log = log.lock().unwrap().clone();
    assert!(log == ["mark"] || log == ["act", "mark"], "{log:?}");
  });
}

/// A downstream that counts its `settled` marks, and does nothing else, for models over
/// [`MemberDoors`].
#[derive(Clone)]
struct CountsMarks(Arc<AtomicUsize>);

impl Downstream<(), u8> for CountsMarks {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, ()>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, ()>, _: u8) -> Result<(), DownstreamClosed<u8>> {
    Ok(())
  }

  fn settled(&mut self, _: Parent<'_, ()>, _: Fate) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }

  fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<()> {
    Poll::Ready(())
  }
}

/// Outcome tags recorded by [`TicketCell`].
const CELL_UNSETTLED: usize = 0;
const CELL_ANSWERED: usize = 1;
const CELL_STOPPED: usize = 2;
const CELL_OTHER: usize = 3;

/// A claim that records its settlement count and outcome kind in loom atomics.
struct TicketCell {
  count: Arc<AtomicUsize>,
  kind: Arc<AtomicUsize>,
}

impl Claim for TicketCell {
  type Answer = u8;
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, outcome: Outcome<u8, ()>) {
    self.count.fetch_add(1, Ordering::SeqCst);
    let tag = match outcome {
      Outcome::Answered(_) => CELL_ANSWERED,
      Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)) => CELL_STOPPED,
      Outcome::Unanswered(_) => CELL_OTHER,
    };
    self.kind.store(tag, Ordering::SeqCst);
  }
}

/// A door over a cell that is closed already, as after a reclaim's first close, with the stop
/// raised: the driver runs the real reclaim, which closes the claims with `Stopped(Aborting)` and
/// tells the mark of any claim or owed mark that comes back; the member runs the shipped
/// `poll_emit` door (either with an unsent output when `!output_left`, or with the output already
/// below and only its flush pending when `output_left`), and then the shipped `answer` door.
fn r22_closed_cell_door(output_left: bool) {
  model(move || {
    let driver_marks = Arc::new(AtomicUsize::new(0));
    let reach = generation::<CountsMarks>();
    drop(reach.downstream().close(&mut Vec::new()));
    let stop = Arc::new(StopSignal::new(Waker::noop().clone()));
    stop.raise(&mut Vec::new());

    let count = Arc::new(AtomicUsize::new(0));
    let kind = Arc::new(AtomicUsize::new(CELL_UNSETTLED));
    let mut lent = vec![Guarded::new(TicketCell {
      count: Arc::clone(&count),
      kind: Arc::clone(&kind),
    })];
    assert!(reach.claims().lend(&mut lent).is_none());

    let late = Arc::new(LateMarks::new());
    let (record, _input) = Record::new();

    let member = {
      let reach = Arc::clone(&reach);
      let stop = Arc::clone(&stop);
      let late = Arc::clone(&late);
      let record = Arc::clone(&record);
      thread::spawn(move || {
        let member_id = Member::new(MemberIndex::new(0), Generation::new(0));
        let mut ledger = Ledger::new(member_id);
        let mut actions = Vec::new();
        ledger.handle(
          LedgerInput::Began {
            kind: TurnKind::Fresh,
            second: false,
            entries: vec![None],
          },
          &mut actions,
        );
        let heartbeat = Heartbeat::new();
        let beat = Beat::new();
        let flusher = Waker::noop().clone();
        let way = Downward {
          cell: reach.downstream(),
          late: &late,
          flusher: &flusher,
          record: &record,
          by: None,
        };
        let filed = [Filed::new((), Position::default())];
        let mut closed = [false; 2];
        let vacated = SyncAtomicBool::new(false);
        let dropped = SyncAtomicBool::new(false);
        let request = crate::requests::GenRequestCell::new();
        let services = crate::requests::ServiceCell::empty();
        let request_dropped = SyncAtomicBool::new(false);
        let state = DoorState {
          heartbeat: &heartbeat,
          beat: &beat,
          stop: &stop,
          closed: &mut closed,
          vacated: &vacated,
          dropped: &dropped,
          request: &request,
          services: &services,
          request_dropped: &request_dropped,
        };
        let mut doors = MemberDoors::new(&mut ledger, reach.claims(), way, &filed, state);
        let mut emit = if output_left {
          Emit::flushing(0)
        } else {
          Emit::new(0, 7_u8)
        };
        let emitted = Doors::<u8, u8>::poll_emit(
          &mut doors,
          &mut Context::from_waker(Waker::noop()),
          &mut emit,
        );
        let answered = Doors::<u8, u8>::answer(&mut doors, 0, 99_u8);
        (emitted, answered.is_err())
      })
    };
    let driver = {
      let reach = Arc::clone(&reach);
      let mut own = CountsMarks(Arc::clone(&driver_marks));
      thread::spawn(move || reclaim(&reach, &mut own, &record))
    };

    let (emitted, answer_refused) = member.join().unwrap();
    driver.join().unwrap();

    assert_eq!(count.load(Ordering::SeqCst), 1, "ticket settled once");
    assert_eq!(
      kind.load(Ordering::SeqCst),
      CELL_STOPPED,
      "ticket must read Stopped(Aborting) in every run"
    );
    if output_left {
      assert!(
        matches!(emitted, Poll::Ready(Ok(()))),
        "door whose output left must answer Ok: {emitted:?}"
      );
    } else {
      assert!(
        matches!(emitted, Poll::Ready(Err(EmitError::GivenUp(7)))),
        "door at a closed cell must hand its output back as GivenUp: {emitted:?}"
      );
    }
    assert!(answer_refused, "answer after give-up must be refused");

    let mut late_marks = Vec::new();
    late.drain(&mut late_marks);
    assert_eq!(
      driver_marks.load(Ordering::SeqCst) + late_marks.len(),
      1,
      "settled mark must be told by driver or owed in late marks, once"
    );
  });
}

#[test]
fn r22_a_door_at_a_closed_cell_gives_its_item_up() {
  r22_closed_cell_door(false);
  r22_closed_cell_door(true);
}

/// A channel's receive cell of the models', and the wait for work that its member parks in it.
type Receive = ReceiverCell<u8, Single, DefaultPolicy<Single>>;

/// One poll of `cell`'s wait for work, with `member`'s waker: answers how many items it took.
fn take(cell: &Receive, member: &std::sync::Arc<MemberWaker>) -> usize {
  let waker = Waker::from(std::sync::Arc::clone(member));
  let mut batch = Vec::new();
  let _ = cell.poll_take(
    &mut Context::from_waker(&waker),
    &mut batch,
    &Quota::up_to(1),
    0,
    &mut Vec::new(),
  );
  batch.len()
}

/// A member's thread, which parks through `member`, and after each park takes once from `cell`,
/// until `done`; it adds what it took to `taken`.
fn sleeper(
  member: &std::sync::Arc<MemberWaker>,
  cell: &Arc<Receive>,
  taken: &Arc<AtomicUsize>,
  done: &Arc<AtomicBool>,
) -> thread::JoinHandle<()> {
  let (member, cell, taken, done) = (
    std::sync::Arc::clone(member),
    Arc::clone(cell),
    Arc::clone(taken),
    Arc::clone(done),
  );
  thread::spawn(move || {
    loop {
      park(&member);
      taken.fetch_add(take(&cell, &member), Ordering::SeqCst);
      if done.load(Ordering::SeqCst) {
        break;
      }
    }
  })
}

/// A starved waiter, passed on: a commit notifies A's parked wait, and A does not poll; the
/// driver's pass races A's late poll; B waits behind. The item is taken once: by A, where its late
/// poll took its wait out before the pass did, and else by B, to whom the pass hands its notice.
#[test]
fn r26_a_starved_waiter_is_passed_on() {
  model(|| {
    let (tx, rx) = fairlane::bounded::<u8>(NonZeroUsize::MIN).unwrap();
    let (a, b) = (MemberWaker::thread(), MemberWaker::thread());
    let (a_cell, b_cell) = (Arc::new(Receive::new()), Arc::new(Receive::new()));
    assert!(a_cell.fill(rx.clone()).is_ok());
    assert!(b_cell.fill(rx.clone()).is_ok());
    // A parks its wait first, and B behind it; then one commit notifies A's.
    assert_eq!(take(&a_cell, &a), 0);
    assert_eq!(take(&b_cell, &b), 0);
    assert!(tx.try_send(Single, 7).is_ok());
    let (taken, done, polling) = (
      Arc::new(AtomicUsize::new(0)),
      Arc::new(AtomicBool::new(false)),
      Arc::new(AtomicBool::new(false)),
    );

    let driver = {
      let a_cell = Arc::clone(&a_cell);
      let rx = rx.clone();
      thread::spawn(move || {
        let _ = a_cell.pass_on(rx, &mut Vec::new());
      })
    };
    let late = {
      let (a, a_cell) = (std::sync::Arc::clone(&a), Arc::clone(&a_cell));
      let (taken, polling) = (Arc::clone(&taken), Arc::clone(&polling));
      thread::spawn(move || {
        polling.store(true, Ordering::SeqCst);
        taken.fetch_add(take(&a_cell, &a), Ordering::SeqCst);
        polling.store(false, Ordering::SeqCst);
      })
    };
    let behind = sleeper(&b, &b_cell, &taken, &done);

    driver.join().unwrap();
    // The item is taken, or A's late poll stands inside its take, or B is woken or inside a poll.
    // Read in this order: B's word, then the late poll's flag, then the count. Each of the two
    // threads adds what it took to the count before it leaves its poll, or clears its flag, so a
    // reading in this order never misses the item on its way to the count.
    let run = b.run().read();
    let late_polls = polling.load(Ordering::SeqCst);
    let took = taken.load(Ordering::SeqCst);
    let ok = took > 0 || late_polls || run.woken || run.in_poll;
    late.join().unwrap();
    done.store(true, Ordering::SeqCst);
    Waker::from(std::sync::Arc::clone(&b)).wake();
    behind.join().unwrap();
    assert!(
      ok,
      "the item is queued, and no member is woken or inside a poll"
    );
    assert_eq!(taken.load(Ordering::SeqCst), 1, "the item is taken once");
  });
}

/// A clone of a node below whose lane holds one item: its door's wait is an owned reserve of
/// that lane, and the unit it is granted rests in it as a permit.
struct Unit {
  tx: Sender<u8>,
  reserve: Option<ReserveOwned<u8, Single, DefaultPolicy<Single>>>,
  permit: Option<OwnedPermit<u8, Single, DefaultPolicy<Single>>>,
}

impl Unit {
  fn new(tx: &Sender<u8>) -> Self {
    Self {
      tx: tx.clone(),
      reserve: None,
      permit: None,
    }
  }
}

impl Clone for Unit {
  fn clone(&self) -> Self {
    Self::new(&self.tx)
  }
}

impl Downstream<(), ()> for Unit {
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    _: Parent<'_, ()>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    if self.permit.is_some() {
      return Poll::Ready(Ok(()));
    }
    let tx = &self.tx;
    let reserve = self.reserve.get_or_insert_with(|| tx.reserve_owned(Single));
    match Pin::new(reserve).poll(cx) {
      Poll::Ready(granted) => {
        self.reserve = None;
        Poll::Ready(
          granted
            .map(|permit| self.permit = Some(permit))
            .map_err(Into::into),
        )
      }
      Poll::Pending => Poll::Pending,
    }
  }

  fn send(&mut self, _: Parent<'_, ()>, (): ()) -> Result<(), DownstreamClosed<()>> {
    Ok(())
  }

  fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<()> {
    Poll::Ready(())
  }
}

/// A door's poll of the reserve in the clone that rests in `cell`, with `member`'s waker: the
/// clone goes back with the waker where the reserve waits. Answers whether the clone holds a unit.
fn ready(cell: &DownstreamCell<Unit, ()>, member: &std::sync::Arc<MemberWaker>) -> bool {
  let Taken::Held((mut clone, _)) = cell.take(None) else {
    return false;
  };
  let waker = Waker::from(std::sync::Arc::clone(member));
  let parent = Parent::filed(&(), Position::default(), None);
  let polled = clone.poll_ready(&mut Context::from_waker(&waker), parent);
  let parked = polled.is_pending().then_some(waker);
  let _ = cell.put(clone, parked, &LateMarks::new());
  matches!(polled, Poll::Ready(Ok(())))
}

/// The same for a reserve of a lane of capacity one: a release grants A's parked reserve, and A
/// does not poll; the driver's real pass changes A's clone for a fresh one, and lets the old one go
/// itself, while A's late poll races it. The unit reaches one reserve, once: A's, where its late
/// poll came first, and else B's.
#[test]
fn r26_a_starved_reserve_is_passed_on() {
  model(|| {
    let (tx, rx) = fairlane::bounded::<u8>(NonZeroUsize::MIN).unwrap();
    assert!(tx.try_send(Single, 0).is_ok());
    let (a, b) = (MemberWaker::thread(), MemberWaker::thread());
    let a_reach = Arc::new(Gen::<Unit>::new(
      Member::new(MemberIndex::new(0), Generation::new(0)),
      std::sync::Arc::clone(&a),
      Arc::new(()),
    ));
    let b_cell = Arc::new(DownstreamCell::<Unit, ()>::new());

    let (record, _input) = Record::new();
    assert!(
      a_reach
        .downstream()
        .fill(Unit::new(&tx), &mut Vec::new())
        .is_ok()
    );
    assert!(b_cell.fill(Unit::new(&tx), &mut Vec::new()).is_ok());
    // A's reserve waits first, and B's behind it; then one release grants A's.
    assert!(!ready(a_reach.downstream(), &a));
    assert!(!ready(&b_cell, &b));
    assert!(matches!(rx.try_recv(), Ok(Some(_))));
    let (granted, done, polling) = (
      Arc::new(AtomicUsize::new(0)),
      Arc::new(AtomicBool::new(false)),
      Arc::new(AtomicBool::new(false)),
    );

    let driver = {
      let (a_reach, tx) = (Arc::clone(&a_reach), tx.clone());
      thread::spawn(move || {
        let mut letting = Letting::default();
        a_reach.pass_on(
          &Bare::new(),
          Standing::Parked,
          Unit::clone,
          &mut OnDriver::<_, _, ()>::new(
            Some(&mut Unit::new(&tx)),
            TeamWords {
              flusher: Waker::noop(),
              record: &record,
              lends: &LateLends::new(),
            },
            &mut letting,
            &mut Vec::new(),
          ),
        );
      })
    };
    let late = {
      let (a, a_reach) = (std::sync::Arc::clone(&a), Arc::clone(&a_reach));
      let (granted, polling) = (Arc::clone(&granted), Arc::clone(&polling));
      thread::spawn(move || {
        polling.store(true, Ordering::SeqCst);
        if ready(a_reach.downstream(), &a) {
          granted.fetch_add(1, Ordering::SeqCst);
        }
        polling.store(false, Ordering::SeqCst);
      })
    };
    let behind = {
      let (b, b_cell) = (std::sync::Arc::clone(&b), Arc::clone(&b_cell));
      let (granted, done) = (Arc::clone(&granted), Arc::clone(&done));
      thread::spawn(move || {
        let mut held = false;
        loop {
          park(&b);
          if !held && ready(&b_cell, &b) {
            held = true;
            granted.fetch_add(1, Ordering::SeqCst);
          }
          if done.load(Ordering::SeqCst) {
            break;
          }
        }
      })
    };

    driver.join().unwrap();
    // Read in this order: B's word, then the late poll's flag, then the count. Each of the two
    // threads counts the unit it was granted before it leaves its poll, or clears its flag, so a
    // reading in this order never misses the unit on its way to the count.
    let run = b.run().read();
    let late_polls = polling.load(Ordering::SeqCst);
    let held = granted.load(Ordering::SeqCst);
    let ok = held > 0 || late_polls || run.woken || run.in_poll;
    late.join().unwrap();
    done.store(true, Ordering::SeqCst);
    Waker::from(std::sync::Arc::clone(&b)).wake();
    behind.join().unwrap();
    assert!(ok, "the unit is granted to a reserve that nobody polls");
    assert_eq!(
      granted.load(Ordering::SeqCst),
      1,
      "the unit reaches one reserve, once"
    );
  });
}

/// A pass wakes the member it passed over. A's late poll takes nothing, and parks a new wait,
/// which the driver's pass, read from an older sample, lets go; then one commit comes. A is woken
/// by the pass, and takes it. A second member is left out: one that waited behind A would take
/// that commit itself, and no reading would show the pass's wake.
#[test]
fn r26_a_pass_wakes_the_member_it_passed_over() {
  model(|| {
    let (tx, rx) = fairlane::bounded::<u8>(NonZeroUsize::MIN).unwrap();
    let a = MemberWaker::thread();
    a.run().wake();
    let a_cell = Arc::new(Receive::new());
    assert!(a_cell.fill(rx.clone()).is_ok());
    let (taken, done) = (
      Arc::new(AtomicUsize::new(0)),
      Arc::new(AtomicBool::new(false)),
    );

    let member = sleeper(&a, &a_cell, &taken, &done);
    let driver = {
      let a_cell = Arc::clone(&a_cell);
      let rx = rx.clone();
      thread::spawn(move || {
        let _ = a_cell.pass_on(rx, &mut Vec::new());
      })
    };
    let producer = thread::spawn(move || assert!(tx.try_send(Single, 7).is_ok()));

    driver.join().unwrap();
    producer.join().unwrap();
    let run = a.run().read();
    let ok = taken.load(Ordering::SeqCst) > 0 || run.woken || run.in_poll;
    done.store(true, Ordering::SeqCst);
    Waker::from(std::sync::Arc::clone(&a)).wake();
    member.join().unwrap();
    assert!(
      ok,
      "the item is queued, and no member is woken or inside a poll"
    );
  });
}
