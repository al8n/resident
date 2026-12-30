use core::{
  convert::Infallible,
  future::{Future, ready},
  panic::AssertUnwindSafe,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  panic::catch_unwind,
  sync::{Arc, LazyLock, Weak, mpsc},
  thread,
};

use super::*;
use crate::{
  CallbackKind, Claim, Generation, Member, MemberIndex, Outcome, OutcomeKind, Stopping, Unanswered,
  catch::{Caught, message},
  cell::{DownstreamCell, LateMarks},
  claim::{Claims, Guarded},
  fact::TurnKind,
  heartbeat::{Beat, Heartbeat},
  ledger::{Action, Input, Ledger},
  member::{DoorState, Downward, MemberDoors, Stepped},
  record::Record,
  stop::{Ends, StopSignal},
  sync::AtomicBool,
  team::Tally,
};

/// A body whose items are numbers, answered with numbers. It makes no output: the downstream of
/// these laws is `()`, which takes none.
struct Body;

impl Work for Body {
  type Item = u32;
  type Output = Infallible;
  type Answer = u32;
  type Fault = ();
  type Stream = ();

  fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<()>> {
    Ok(())
  }
}

/// The name of each outcome a claim was settled with, in order.
type Log = std::sync::Arc<std::sync::Mutex<Vec<OutcomeKind>>>;

/// A claim that keeps the name of each outcome it is settled with. Its `settle`, and its
/// `is_withdrawn`, panic where they are asked to. Given its cell, its `is_withdrawn` closes that
/// cell before its caller lets go: from another thread, or from its own.
#[derive(Default)]
struct Kept {
  log: Log,
  withdrawn: bool,
  settle_panics: bool,
  reading_panics: bool,
  closes_in_reading: Option<Weak<Claims<Kept>>>,
  closes_on_its_thread: Option<Weak<Claims<Kept>>>,
}

impl Claim for Kept {
  type Answer = u32;
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn is_withdrawn(&self) -> bool {
    if self.reading_panics {
      panic!("an `is_withdrawn` that panics");
    }
    if let Some(cell) = self.closes_in_reading.as_ref().and_then(Weak::upgrade) {
      // The supervisor settles the cell during this reading, on another thread, and only then
      // does the caller let go. The wait is ten seconds at most: a reading that held the cell's
      // lock fails the law, and hangs nothing.
      let (closed, answered) = mpsc::channel();
      thread::spawn(move || {
        for claim in cell.close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new()) {
          claim.settle(
            Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)),
            &Tally::new(),
            &mut Vec::new(),
          );
        }
        let _ = closed.send(());
      });
      let _ = answered.recv_timeout(Duration::from_secs(10));
      return true;
    }
    if let Some(cell) = self.closes_on_its_thread.as_ref().and_then(Weak::upgrade) {
      // The cell is closed while this claim is out for its reading: the close answers no claim,
      // and the reading settles this one once it is back.
      for claim in cell.close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new()) {
        claim.settle(
          Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)),
          &Tally::new(),
          &mut Vec::new(),
        );
      }
    }
    self.withdrawn
  }

  fn settle(self, outcome: Outcome<u32, ()>) {
    self.log.lock().unwrap().push(outcome.kind());
    if self.settle_panics {
      panic!("a `settle` that panics");
    }
  }
}

fn kept(claim: Kept) -> (Guarded<Kept>, Log) {
  let log = Log::clone(&claim.log);
  (Guarded::new(claim), log)
}

fn names(log: &Log) -> Vec<OutcomeKind> {
  log.lock().unwrap().clone()
}

/// What `input` calls for, appended to a list of its own.
fn handle(ledger: &mut Ledger, input: Input) -> Vec<Action> {
  let mut actions = Vec::new();
  ledger.handle(input, &mut actions);
  actions
}

/// The claims of a fresh turn of one entry for each, lent as a member lends them, and the ledger
/// that was told so.
fn lent(mut claims: Vec<Guarded<Kept>>) -> (Ledger, Claims<Kept>) {
  let mut ledger = Ledger::new(Member::new(MemberIndex::new(0), Generation::new(0)));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![None; claims.len()],
    },
  );
  assert_eq!(began, [Action::Lend]);
  let cell = Claims::new();
  assert!(cell.lend(&mut claims).is_none());
  cell.compact();
  (ledger, cell)
}

/// Runs what the ledger answered at the end of a call that returned `Ok`, as a driver would: each
/// `Settle` takes its claim, where it is still there, and settles it.
fn drive(claims: &Claims<Kept>, actions: Vec<Action>) {
  for action in actions {
    match action {
      Action::Settle(at, OutcomeKind::Forgotten) => {
        if let Some(claim) = claims.take(at) {
          claim.settle(
            Outcome::Unanswered(Unanswered::Forgotten),
            &Tally::new(),
            &mut Vec::new(),
          );
        }
      }
      Action::Report(_) => {}
      other => panic!("this driver runs no {other:?}"),
    }
  }
}

struct Harness {
  below: DownstreamCell<(), ()>,
  late: LateMarks<()>,
  record: crate::sync::Arc<Record>,
  _input: crate::record::Counted,
  heartbeat: Heartbeat,
  beat: Beat,
  stop: StopSignal,
  closed: [bool; 2],
  vacated: AtomicBool,
  dropped: AtomicBool,
  request: crate::requests::GenRequestCell,
  services: crate::requests::ServiceCell,
  request_dropped: AtomicBool,
}

fn member_waker() -> (Arc<MemberWaker>, Waker) {
  let member = MemberWaker::thread();
  let waker = Waker::from(Arc::clone(&member));
  (member, waker)
}

impl Harness {
  fn new() -> Self {
    let (record, input) = Record::new();
    Self {
      below: DownstreamCell::new(),
      late: LateMarks::new(),
      record,
      _input: input,
      heartbeat: Heartbeat::new(),
      beat: Beat::new(),
      stop: StopSignal::new(Waker::noop().clone()),
      closed: [false; 2],
      vacated: AtomicBool::new(false),
      dropped: AtomicBool::new(false),
      request: crate::requests::GenRequestCell::new(),
      services: crate::requests::ServiceCell::empty(),
      request_dropped: AtomicBool::new(false),
    }
  }

  fn doors<'t>(
    &'t mut self,
    ledger: &'t mut Ledger,
    claims: &'t Claims<Kept>,
  ) -> MemberDoors<'t, Kept, ()> {
    MemberDoors::new(
      ledger,
      claims,
      Downward {
        cell: &self.below,
        late: &self.late,
        flusher: Waker::noop(),
        record: &self.record,
        by: None,
      },
      &[],
      DoorState {
        heartbeat: &self.heartbeat,
        beat: &self.beat,
        stop: &self.stop,
        closed: &mut self.closed,
        vacated: &self.vacated,
        dropped: &self.dropped,
        request: &self.request,
        services: &self.services,
        request_dropped: &self.request_dropped,
      },
    )
  }
}

#[test]
fn an_answer_settles_at_once_and_the_end_forgets_the_rest() {
  let (first, first_log) = kept(Kept::default());
  let (second, second_log) = kept(Kept::default());
  let (mut ledger, claims) = lent(vec![first, second]);
  let items = [1_u32, 2];
  {
    let (member, waker) = member_waker();
    let mut harness = Harness::new();
    let mut doors = harness.doors(&mut ledger, &claims);
    let mut turn = Turn::<Body>::new(&items, false, &mut doors, &member, &waker);
    assert!(turn.answer(0, 10).is_ok());
    assert_eq!(names(&first_log), [OutcomeKind::Answered]);
    assert!(names(&second_log).is_empty());
  }
  drive(&claims, handle(&mut ledger, Input::CallReturned(Ok(()))));
  drop(claims);
  assert_eq!(names(&first_log), [OutcomeKind::Answered]);
  assert_eq!(names(&second_log), [OutcomeKind::Forgotten]);
}

#[test]
fn a_second_answer_is_handed_back() {
  let (only, log) = kept(Kept::default());
  let (mut ledger, claims) = lent(vec![only]);
  let items = [1_u32];
  let (member, waker) = member_waker();
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  let mut turn = Turn::<Body>::new(&items, false, &mut doors, &member, &waker);
  assert!(turn.answer(0, 10).is_ok());
  assert!(turn.is_answered(0));
  assert!(!turn.is_given_up(0));
  let again = turn.answer(0, 11).map_err(AlreadySettled::into_inner);
  assert_eq!(again, Err(11));
  assert_eq!(names(&log), [OutcomeKind::Answered]);
}

#[test]
fn an_answer_after_a_settlement_by_the_supervisor_is_handed_back() {
  let (only, log) = kept(Kept::default());
  let (mut ledger, claims) = lent(vec![only]);
  for claim in claims.close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new()) {
    claim.settle(
      Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)),
      &Tally::new(),
      &mut Vec::new(),
    );
  }
  let items = [1_u32];
  let (member, waker) = member_waker();
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  let mut turn = Turn::<Body>::new(&items, false, &mut doors, &member, &waker);
  assert!(turn.is_answered(0));
  assert!(turn.is_given_up(0));
  let answered = turn.answer(0, 10).map_err(AlreadySettled::into_inner);
  assert_eq!(answered, Err(10));
  assert_eq!(names(&log), [OutcomeKind::Stopped]);
}

#[test]
fn a_settle_that_panics_at_an_answer_leaves_the_call_whole_and_is_caught() {
  let (only, log) = kept(Kept {
    settle_panics: true,
    ..Kept::default()
  });
  let (mut ledger, claims) = lent(vec![only]);
  let items = [1_u32];
  let (member, waker) = member_waker();
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  {
    let mut turn = Turn::<Body>::new(&items, false, &mut doors, &member, &waker);
    assert!(turn.answer(0, 10).is_ok());
    assert!(turn.is_answered(0));
  }
  assert_eq!(doors.caught().len(), 1);
  assert_eq!(names(&log), [OutcomeKind::Answered]);
}

#[test]
fn an_is_withdrawn_that_panics_reads_false_and_is_caught() {
  let (panics, panics_log) = kept(Kept {
    reading_panics: true,
    ..Kept::default()
  });
  let (withdrawn, _) = kept(Kept {
    withdrawn: true,
    ..Kept::default()
  });
  let (mut ledger, claims) = lent(vec![panics, withdrawn]);
  let items = [1_u32, 2];
  let (member, waker) = member_waker();
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  {
    let turn = Turn::<Body>::new(&items, false, &mut doors, &member, &waker);
    assert!(!turn.is_withdrawn(0));
    assert!(!turn.is_answered(0));
    assert!(turn.is_withdrawn(1));
  }
  assert_eq!(doors.caught().len(), 1);
  assert!(names(&panics_log).is_empty());
}

#[test]
fn a_position_past_the_end_panics() {
  let (only, _) = kept(Kept::default());
  let (mut ledger, claims) = lent(vec![only]);
  let items = [1_u32];
  let (member, waker) = member_waker();
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  let mut turn = Turn::<Body>::new(&items, false, &mut doors, &member, &waker);
  assert!(catch_unwind(AssertUnwindSafe(|| turn.is_answered(1))).is_err());
  assert!(catch_unwind(AssertUnwindSafe(|| turn.is_given_up(1))).is_err());
  assert!(catch_unwind(AssertUnwindSafe(|| turn.is_withdrawn(1))).is_err());
  assert!(catch_unwind(AssertUnwindSafe(|| turn.is_last(1))).is_err());
  assert!(catch_unwind(AssertUnwindSafe(|| turn.answer(1, 10))).is_err());
  assert!(!turn.is_answered(0));
}

#[test]
fn a_withdrawal_after_a_settlement_during_the_reading_reads_false() {
  let claims = Arc::new(Claims::new());
  let (claim, log) = kept(Kept {
    closes_in_reading: Some(Arc::downgrade(&claims)),
    ..Kept::default()
  });
  let mut ledger = Ledger::new(Member::new(MemberIndex::new(0), Generation::new(0)));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![None],
    },
  );
  assert_eq!(began, [Action::Lend]);
  assert!(claims.lend(&mut vec![claim]).is_none());
  claims.compact();
  let items = [1_u32];
  let (member, waker) = member_waker();
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  {
    let turn = Turn::<Body>::new(&items, false, &mut doors, &member, &waker);
    assert!(!turn.is_withdrawn(0));
    assert!(turn.is_answered(0));
  }
  assert!(doors.caught().is_empty());
  assert_eq!(names(&log), [OutcomeKind::Stopped]);
}

/// The names of the calls that `caught` holds, in order.
fn calls(caught: &[Caught]) -> Vec<CallbackKind> {
  caught.iter().map(|caught| caught.call).collect()
}

#[test]
fn a_caught_panic_keeps_the_name_of_its_call() {
  let items = [1_u32];

  let (reading, _) = kept(Kept {
    reading_panics: true,
    ..Kept::default()
  });
  let (mut ledger, claims) = lent(vec![reading]);
  let (member, waker) = member_waker();
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  assert!(!Turn::<Body>::new(&items, false, &mut doors, &member, &waker).is_withdrawn(0));
  let caught = doors.caught();
  assert_eq!(calls(&caught), [CallbackKind::IsWithdrawn]);
  assert_eq!(
    message(caught[0].payload()).as_str(),
    "an `is_withdrawn` that panics"
  );

  let (settling, log) = kept(Kept {
    settle_panics: true,
    ..Kept::default()
  });
  let (mut ledger, claims) = lent(vec![settling]);
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  assert!(
    Turn::<Body>::new(&items, false, &mut doors, &member, &waker)
      .answer(0, 10)
      .is_ok()
  );
  let caught = doors.caught();
  assert_eq!(calls(&caught), [CallbackKind::Settle]);
  assert_eq!(
    message(caught[0].payload()).as_str(),
    "a `settle` that panics"
  );
  assert_eq!(names(&log), [OutcomeKind::Answered]);

  // The supervisor's close lands while the claim is out for its reading: the reading settles the
  // claim once it is back, and what that `settle` panicked with is handed back to the doors.
  let claims = Arc::new(Claims::new());
  let (closing, log) = kept(Kept {
    settle_panics: true,
    closes_on_its_thread: Some(Arc::downgrade(&claims)),
    ..Kept::default()
  });
  let mut ledger = Ledger::new(Member::new(MemberIndex::new(0), Generation::new(0)));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![None],
    },
  );
  assert_eq!(began, [Action::Lend]);
  assert!(claims.lend(&mut vec![closing]).is_none());
  claims.compact();
  let (member, waker) = member_waker();
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  {
    let turn = Turn::<Body>::new(&items, false, &mut doors, &member, &waker);
    assert!(!turn.is_withdrawn(0));
    assert!(turn.is_answered(0));
  }
  assert_eq!(calls(&doors.caught()), [CallbackKind::Settle]);
  assert_eq!(names(&log), [OutcomeKind::Stopped]);
}

/// An answer that notes, at its drop, whether its thread was unwinding; and whose drop panics,
/// but never in a drop that an unwind runs.
struct Breaks(Arc<std::sync::atomic::AtomicBool>);

impl Drop for Breaks {
  fn drop(&mut self) {
    let unwinding = thread::panicking();
    self.0.store(unwinding, std::sync::atomic::Ordering::SeqCst);
    if !unwinding {
      panic!("an answer whose drop panics");
    }
  }
}

/// A body whose answers are [`Breaks`].
struct Breaking;

impl Work for Breaking {
  type Item = u32;
  type Output = Infallible;
  type Answer = Breaks;
  type Fault = ();
  type Stream = ();

  fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<()>> {
    Ok(())
  }
}

/// Doors that a door's misused position never reaches.
struct Unreached;

impl Doors<Infallible, Breaks> for Unreached {
  fn is_answered(&self, _: usize) -> bool {
    unreachable!("a misused position reaches no door")
  }

  fn is_given_up(&self, _: usize) -> bool {
    unreachable!("a misused position reaches no door")
  }

  fn is_withdrawn(&self, _: usize) -> bool {
    unreachable!("a misused position reaches no door")
  }

  fn is_stopping(&self) -> bool {
    unreachable!("a misused position reaches no door")
  }

  fn door_dropped(&self) {
    unreachable!("a misused position reaches no door")
  }

  fn request_dropped(&self) {
    unreachable!("a misused position reaches no door")
  }

  fn answer(&mut self, _: usize, answer: Breaks) -> Result<(), AlreadySettled<Breaks>> {
    Err(AlreadySettled::new(answer))
  }

  fn emit_step(
    &mut self,
    _: &mut Context<'_>,
    _: &mut Emit<Infallible>,
  ) -> Stepped<Result<(), EmitError<Infallible>>> {
    unreachable!("a misused position reaches no door")
  }

  fn request_step(&mut self, _: &mut Context<'_>, _: &mut dyn RequestDrive) -> Stepped<()> {
    unreachable!("a misused position reaches no door")
  }
}

#[test]
fn an_answer_at_no_position_is_let_go_before_the_panic() {
  let items = [1_u32];
  let (member, waker) = member_waker();
  let mut doors = Unreached;
  let mut turn = Turn::<Breaking>::new(&items, false, &mut doors, &member, &waker);
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  let answer = Breaks(Arc::clone(&unwinding));
  let unwound = catch_unwind(AssertUnwindSafe(|| turn.answer(1, answer)));
  // The position's panic is the one that goes on; the answer went before it, with no unwind.
  let Err(payload) = unwound else {
    panic!("a position past the turn's end panics");
  };
  assert_eq!(
    message(&*payload),
    "the turn lends 1 items, and has none at position 1"
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));
}

/// A body whose outputs are [`Breaks`], to test `emit`'s out-of-bounds cleanup and step loop.
struct Emitting;

impl Work for Emitting {
  type Item = u32;
  type Output = Breaks;
  type Answer = u32;
  type Fault = ();
  type Stream = ();

  fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<()>> {
    Ok(())
  }
}

/// Doors that step `emit` through `Go`, `Park`, and `Done` while tracking whether stopping is set.
struct SteppingDoors {
  stopping: bool,
  parks_left: usize,
  waker: Waker,
  steps: usize,
}

impl Doors<Breaks, u32> for SteppingDoors {
  fn is_answered(&self, _: usize) -> bool {
    false
  }

  fn is_given_up(&self, _: usize) -> bool {
    false
  }

  fn is_withdrawn(&self, _: usize) -> bool {
    false
  }

  fn is_stopping(&self) -> bool {
    self.stopping
  }

  fn door_dropped(&self) {}

  fn request_dropped(&self) {}

  fn answer(&mut self, _: usize, _: u32) -> Result<(), AlreadySettled<u32>> {
    Ok(())
  }

  fn emit_step(
    &mut self,
    _: &mut Context<'_>,
    emit: &mut Emit<Breaks>,
  ) -> Stepped<Result<(), EmitError<Breaks>>> {
    self.steps += 1;
    if self.steps == 1 {
      return Stepped::Go;
    }
    if self.parks_left > 0 {
      self.parks_left -= 1;
      self.waker.wake_by_ref();
      return Stepped::Park;
    }
    drop(emit.output.take());
    Stepped::Done(Ok(()))
  }

  fn request_step(&mut self, _: &mut Context<'_>, _: &mut dyn RequestDrive) -> Stepped<()> {
    Stepped::Done(())
  }
}

#[test]
fn emit_parks_until_done_and_reads_stopping() {
  fn assert_send<T: Send>() {}
  assert_send::<Turn<'_, Body>>();

  let items = [1_u32];
  let (member, waker) = member_waker();
  let mut doors = SteppingDoors {
    stopping: true,
    parks_left: 1,
    waker: waker.clone(),
    steps: 0,
  };
  let mut turn = Turn::<Emitting>::new(&items, false, &mut doors, &member, &waker);
  assert!(turn.is_stopping());
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  let unwound = catch_unwind(AssertUnwindSafe(|| {
    let output = Breaks(Arc::clone(&unwinding));
    drop(turn.emit(1, output));
  }));
  let Err(payload) = unwound else {
    panic!("a position past the turn's end panics");
  };
  assert_eq!(
    message(&*payload),
    "the turn lends 1 items, and has none at position 1"
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));
  assert_eq!(doors.steps, 0);
}

struct PlainEmitting;

impl Work for PlainEmitting {
  type Item = u32;
  type Output = u32;
  type Answer = u32;
  type Fault = ();
  type Stream = ();

  fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<()>> {
    Ok(())
  }
}

struct PlainSteppingDoors {
  parks_left: usize,
  waker: Waker,
  steps: usize,
  received: Vec<u32>,
}

impl Doors<u32, u32> for PlainSteppingDoors {
  fn is_answered(&self, _: usize) -> bool {
    false
  }

  fn is_given_up(&self, _: usize) -> bool {
    false
  }

  fn is_withdrawn(&self, _: usize) -> bool {
    false
  }

  fn is_stopping(&self) -> bool {
    false
  }

  fn door_dropped(&self) {}

  fn request_dropped(&self) {}

  fn answer(&mut self, _: usize, _: u32) -> Result<(), AlreadySettled<u32>> {
    Ok(())
  }

  fn emit_step(
    &mut self,
    _: &mut Context<'_>,
    emit: &mut Emit<u32>,
  ) -> Stepped<Result<(), EmitError<u32>>> {
    self.steps += 1;
    if self.steps == 1 {
      return Stepped::Go;
    }
    if self.parks_left > 0 {
      self.parks_left -= 1;
      self.waker.wake_by_ref();
      return Stepped::Park;
    }
    if let Some(output) = emit.output.take() {
      self.received.push(output);
    }
    Stepped::Done(Ok(()))
  }

  fn request_step(&mut self, _: &mut Context<'_>, _: &mut dyn RequestDrive) -> Stepped<()> {
    Stepped::Done(())
  }
}

#[test]
fn emit_steps_through_go_and_park_to_done() {
  let items = [1_u32];
  let (member, waker) = member_waker();
  let mut doors = PlainSteppingDoors {
    parks_left: 1,
    waker: waker.clone(),
    steps: 0,
    received: Vec::new(),
  };
  {
    let mut turn = Turn::<PlainEmitting>::new(&items, false, &mut doors, &member, &waker);
    assert!(!turn.is_stopping());
    assert!(turn.emit(0, 42).is_ok());
  }
  assert_eq!(doors.steps, 3);
  assert_eq!(doors.received, [42]);
}

struct AsyncBody;

impl AsyncWork for AsyncBody {
  type Item = u32;
  type Output = Infallible;
  type Answer = u32;
  type Fault = ();
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    _: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<()>>> + Send {
    ready(Ok(()))
  }
}

struct AsyncBreaking;

impl AsyncWork for AsyncBreaking {
  type Item = u32;
  type Output = Infallible;
  type Answer = Breaks;
  type Fault = ();
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    _: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<()>>> + Send {
    ready(Ok(()))
  }
}

struct AsyncEmitting;

impl AsyncWork for AsyncEmitting {
  type Item = u32;
  type Output = Breaks;
  type Answer = u32;
  type Fault = ();
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    _: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<()>>> + Send {
    ready(Ok(()))
  }
}

struct AsyncPlainEmitting;

impl AsyncWork for AsyncPlainEmitting {
  type Item = u32;
  type Output = u32;
  type Answer = u32;
  type Fault = ();
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    _: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<()>>> + Send {
    ready(Ok(()))
  }
}

fn never() -> Ends<'static> {
  static NEVER: LazyLock<(StopSignal, Heartbeat)> =
    LazyLock::new(|| (StopSignal::new(Waker::noop().clone()), Heartbeat::new()));
  let (stop, heartbeat) = &*NEVER;
  Ends::new(stop, heartbeat)
}

#[test]
fn async_turn_predicates_and_answer_match_doors() {
  let (first, first_log) = kept(Kept::default());
  let (second, second_log) = kept(Kept {
    withdrawn: true,
    ..Kept::default()
  });
  let (mut ledger, claims) = lent(vec![first, second]);
  let items = [10_u32, 20];
  {
    let mut harness = Harness::new();
    let mut doors = harness.doors(&mut ledger, &claims);
    let mut turn = AsyncTurn::<AsyncBody>::new(&items, false, &mut doors, never());
    assert_eq!(turn.items(), &[10, 20]);
    assert!(!turn.is_last(0));
    assert!(!turn.is_stopping());
    assert!(!turn.is_answered(0));
    assert!(!turn.is_given_up(0));
    assert!(turn.is_withdrawn(1));

    assert!(turn.answer(0, 100).is_ok());
    assert!(turn.is_answered(0));
    assert!(!turn.is_given_up(0));
    let again = turn.answer(0, 101).map_err(AlreadySettled::into_inner);
    assert_eq!(again, Err(101));
    assert_eq!(names(&first_log), [OutcomeKind::Answered]);
    assert!(names(&second_log).is_empty());
  }
  for claim in claims.close(Unanswered::Stopped(Stopping::Aborting), &mut Vec::new()) {
    claim.settle(
      Outcome::Unanswered(Unanswered::Stopped(Stopping::Aborting)),
      &Tally::new(),
      &mut Vec::new(),
    );
  }
  let mut harness = Harness::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  let mut turn = AsyncTurn::<AsyncBody>::new(&items, true, &mut doors, never());
  assert!(turn.is_last(1));
  assert!(turn.is_answered(1));
  assert!(turn.is_given_up(1));
  assert_eq!(
    turn.answer(1, 200).map_err(AlreadySettled::into_inner),
    Err(200)
  );
  assert_eq!(names(&second_log), [OutcomeKind::Stopped]);
}

#[test]
fn async_turn_out_of_bounds_discards_before_panicking() {
  let items = [1_u32];
  let mut doors = Unreached;
  let mut turn = AsyncTurn::<AsyncBreaking>::new(&items, false, &mut doors, never());
  assert!(catch_unwind(AssertUnwindSafe(|| turn.is_answered(1))).is_err());
  assert!(catch_unwind(AssertUnwindSafe(|| turn.is_given_up(1))).is_err());
  assert!(catch_unwind(AssertUnwindSafe(|| turn.is_withdrawn(1))).is_err());
  assert!(catch_unwind(AssertUnwindSafe(|| turn.is_last(1))).is_err());

  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  let answer = Breaks(Arc::clone(&unwinding));
  let Err(payload) = catch_unwind(AssertUnwindSafe(|| turn.answer(1, answer))) else {
    panic!("a position past the turn's end panics");
  };
  assert_eq!(
    message(&*payload),
    "the turn lends 1 items, and has none at position 1"
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));

  let (_, waker) = member_waker();
  let mut doors = SteppingDoors {
    stopping: true,
    parks_left: 1,
    waker,
    steps: 0,
  };
  let mut turn = AsyncTurn::<AsyncEmitting>::new(&items, false, &mut doors, never());
  assert!(turn.is_stopping());
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
    let output = Breaks(Arc::clone(&unwinding));
    drop(turn.emit(1, output));
  })) else {
    panic!("a position past the turn's end panics");
  };
  assert_eq!(
    message(&*payload),
    "the turn lends 1 items, and has none at position 1"
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));
  assert_eq!(doors.steps, 0);
}

#[test]
fn async_turn_emit_steps_through_pending_and_panics_after_ready() {
  fn assert_send<T: Send>() {}
  fn assert_send_val<T: Send>(_: &T) {}
  fn assert_generic_emit_send<W: AsyncWork>(turn: &mut AsyncTurn<'_, W>, output: W::Output)
  where
    W::Output: Send,
  {
    let fut = turn.emit(0, output);
    assert_send_val(&fut);
  }
  let _ = assert_generic_emit_send::<AsyncPlainEmitting>;
  assert_send::<AsyncTurn<'_, AsyncPlainEmitting>>();

  let items = [1_u32];
  let (_, waker) = member_waker();
  let mut doors = PlainSteppingDoors {
    parks_left: 1,
    waker: waker.clone(),
    steps: 0,
    received: Vec::new(),
  };
  {
    let mut turn = AsyncTurn::<AsyncPlainEmitting>::new(&items, false, &mut doors, never());
    let mut fut = pin!(turn.emit(0, 42));
    assert_send_val(&fut);
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
    let repolled = catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(&mut cx)));
    assert!(repolled.is_err());
  }
  assert_eq!(doors.steps, 3);
  assert_eq!(doors.received, [42]);
}

#[test]
fn async_turn_unpolled_emit_discards_output_safely() {
  let items = [1_u32];
  let (_, waker) = member_waker();
  let mut doors = SteppingDoors {
    stopping: false,
    parks_left: 1,
    waker,
    steps: 0,
  };
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  {
    let mut turn = AsyncTurn::<AsyncEmitting>::new(&items, false, &mut doors, never());
    let fut = turn.emit(0, Breaks(Arc::clone(&unwinding)));
    drop(fut);
  }
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));
  assert_eq!(doors.steps, 0);
}

struct DropCountingDoors {
  parks_left: usize,
  waker: Waker,
  door_drops: std::sync::atomic::AtomicUsize,
}

impl Doors<Breaks, u32> for DropCountingDoors {
  fn is_answered(&self, _: usize) -> bool {
    false
  }

  fn is_given_up(&self, _: usize) -> bool {
    false
  }

  fn is_withdrawn(&self, _: usize) -> bool {
    false
  }

  fn is_stopping(&self) -> bool {
    false
  }

  fn door_dropped(&self) {
    self
      .door_drops
      .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
  }

  fn request_dropped(&self) {}

  fn answer(&mut self, _: usize, _: u32) -> Result<(), AlreadySettled<u32>> {
    Ok(())
  }

  fn emit_step(
    &mut self,
    _: &mut Context<'_>,
    emit: &mut Emit<Breaks>,
  ) -> Stepped<Result<(), EmitError<Breaks>>> {
    if self.parks_left > 0 {
      self.parks_left -= 1;
      self.waker.wake_by_ref();
      return Stepped::Park;
    }
    if let Some(output) = emit.output.take() {
      discard(output);
    }
    Stepped::Done(Ok(()))
  }

  fn request_step(&mut self, _: &mut Context<'_>, _: &mut dyn RequestDrive) -> Stepped<()> {
    Stepped::Done(())
  }
}

#[test]
fn async_turn_emit_notes_drop_only_when_polled_and_pending() {
  let items = [1_u32];
  let (_, waker) = member_waker();

  // Case 1: unpolled drop notes nothing and discards output safely.
  let mut doors = DropCountingDoors {
    parks_left: 1,
    waker: waker.clone(),
    door_drops: std::sync::atomic::AtomicUsize::new(0),
  };
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  {
    let mut turn = AsyncTurn::<AsyncEmitting>::new(&items, false, &mut doors, never());
    let fut = turn.emit(0, Breaks(Arc::clone(&unwinding)));
    drop(fut);
  }
  assert_eq!(
    doors.door_drops.load(std::sync::atomic::Ordering::SeqCst),
    0
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));

  // Case 2: polled once -> Pending, then dropped -> notes door_dropped once and discards output.
  let mut doors = DropCountingDoors {
    parks_left: 1,
    waker: waker.clone(),
    door_drops: std::sync::atomic::AtomicUsize::new(0),
  };
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  {
    let mut turn = AsyncTurn::<AsyncEmitting>::new(&items, false, &mut doors, never());
    let mut fut = pin!(turn.emit(0, Breaks(Arc::clone(&unwinding))));
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }
  assert_eq!(
    doors.door_drops.load(std::sync::atomic::Ordering::SeqCst),
    1
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));

  // Case 3: polled through Pending to Ready -> notes nothing on drop.
  let mut doors = DropCountingDoors {
    parks_left: 1,
    waker: waker.clone(),
    door_drops: std::sync::atomic::AtomicUsize::new(0),
  };
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  {
    let mut turn = AsyncTurn::<AsyncEmitting>::new(&items, false, &mut doors, never());
    let mut fut = pin!(turn.emit(0, Breaks(Arc::clone(&unwinding))));
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
  }
  assert_eq!(
    doors.door_drops.load(std::sync::atomic::Ordering::SeqCst),
    0
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));
}

#[derive(Clone, Copy)]
struct TestSvc;

impl Service for TestSvc {
  type Request = Breaks;
  type Response = u32;
  type Error = &'static str;
  type Fault = &'static str;
  type Lane = crate::Priority;
}

#[derive(Clone, Copy)]
struct PlainSvc;

impl Service for PlainSvc {
  type Request = u32;
  type Response = u32;
  type Error = &'static str;
  type Fault = &'static str;
  type Lane = crate::Priority;
}

impl Calls<PlainSvc> for PlainEmitting {}
impl Calls<TestSvc> for AsyncEmitting {}
impl Calls<PlainSvc> for AsyncPlainEmitting {}

struct RequestSteppingDoors {
  parks_left: usize,
  waker: Waker,
  steps: usize,
  request_drops: std::sync::atomic::AtomicUsize,
}

impl Doors<u32, u32> for RequestSteppingDoors {
  fn is_answered(&self, _: usize) -> bool {
    false
  }

  fn is_given_up(&self, _: usize) -> bool {
    false
  }

  fn is_withdrawn(&self, _: usize) -> bool {
    false
  }

  fn is_stopping(&self) -> bool {
    false
  }

  fn door_dropped(&self) {}

  fn request_dropped(&self) {
    self
      .request_drops
      .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
  }

  fn answer(&mut self, _: usize, _: u32) -> Result<(), AlreadySettled<u32>> {
    Ok(())
  }

  fn emit_step(
    &mut self,
    _: &mut Context<'_>,
    _: &mut Emit<u32>,
  ) -> Stepped<Result<(), EmitError<u32>>> {
    Stepped::Done(Ok(()))
  }

  fn request_step(&mut self, _: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()> {
    self.steps += 1;
    if self.steps == 1 {
      return Stepped::Go;
    }
    if self.parks_left > 0 {
      self.parks_left -= 1;
      self.waker.wake_by_ref();
      return Stepped::Park;
    }
    request.finish_withdrawn();
    Stepped::Done(())
  }
}

#[test]
fn turn_request_steps_through_go_and_park_to_done() {
  let items = [1_u32];
  let (member, waker) = member_waker();
  let mut doors = RequestSteppingDoors {
    parks_left: 1,
    waker: waker.clone(),
    steps: 0,
    request_drops: std::sync::atomic::AtomicUsize::new(0),
  };
  {
    let mut turn = Turn::<PlainEmitting>::new(&items, false, &mut doors, &member, &waker);
    let outcome = turn.request(PlainSvc, crate::Priority::Batch, 7);
    assert!(matches!(
      outcome,
      Err(RequestError::Unanswered(Unanswered::Withdrawn))
    ));
  }
  assert_eq!(doors.steps, 3);
  assert_eq!(
    doors
      .request_drops
      .load(std::sync::atomic::Ordering::SeqCst),
    0
  );
}

#[test]
fn async_turn_request_is_send_and_steps_to_ready() {
  fn assert_send_val<T: Send>(_: &T) {}
  fn assert_generic_request_send<W: AsyncWork + Calls<K>, K: Service>(
    turn: &mut AsyncTurn<'_, W>,
    service: K,
    lane: K::Lane,
    req: K::Request,
  ) where
    K::Request: Send,
    K::Response: Send,
    K::Error: Send,
    K::Fault: Send + Sync,
  {
    let fut = turn.request(service, lane, req);
    assert_send_val(&fut);
  }
  let _ = assert_generic_request_send::<AsyncPlainEmitting, PlainSvc>;

  let items = [1_u32];
  let (_, waker) = member_waker();
  let mut doors = RequestSteppingDoors {
    parks_left: 1,
    waker: waker.clone(),
    steps: 0,
    request_drops: std::sync::atomic::AtomicUsize::new(0),
  };
  {
    let mut turn = AsyncTurn::<AsyncPlainEmitting>::new(&items, false, &mut doors, never());
    let mut fut = pin!(turn.request(PlainSvc, crate::Priority::Batch, 9));
    assert_send_val(&fut);
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(matches!(
      fut.as_mut().poll(&mut cx),
      Poll::Ready(Err(RequestError::Unanswered(Unanswered::Withdrawn)))
    ));
    let repolled = catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(&mut cx)));
    assert!(repolled.is_err());
  }
  assert_eq!(doors.steps, 3);
  assert_eq!(
    doors
      .request_drops
      .load(std::sync::atomic::Ordering::SeqCst),
    0
  );
}

struct RequestDropCountingDoors {
  parks_left: usize,
  waker: Waker,
  request_drops: std::sync::atomic::AtomicUsize,
}

impl Doors<Breaks, u32> for RequestDropCountingDoors {
  fn is_answered(&self, _: usize) -> bool {
    false
  }

  fn is_given_up(&self, _: usize) -> bool {
    false
  }

  fn is_withdrawn(&self, _: usize) -> bool {
    false
  }

  fn is_stopping(&self) -> bool {
    false
  }

  fn door_dropped(&self) {}

  fn request_dropped(&self) {
    self
      .request_drops
      .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
  }

  fn answer(&mut self, _: usize, _: u32) -> Result<(), AlreadySettled<u32>> {
    Ok(())
  }

  fn emit_step(
    &mut self,
    _: &mut Context<'_>,
    _: &mut Emit<Breaks>,
  ) -> Stepped<Result<(), EmitError<Breaks>>> {
    Stepped::Done(Ok(()))
  }

  fn request_step(&mut self, _: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()> {
    if self.parks_left > 0 {
      self.parks_left -= 1;
      self.waker.wake_by_ref();
      return Stepped::Park;
    }
    request.drop_pending(&mut Vec::new());
    request.finish_withdrawn();
    Stepped::Done(())
  }
}

#[test]
fn async_turn_request_notes_drop_only_when_polled_and_pending() {
  let items = [1_u32];
  let (_, waker) = member_waker();

  // Case 1: unpolled drop notes nothing and discards unsent request safely.
  let mut doors = RequestDropCountingDoors {
    parks_left: 1,
    waker: waker.clone(),
    request_drops: std::sync::atomic::AtomicUsize::new(0),
  };
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  {
    let mut turn = AsyncTurn::<AsyncEmitting>::new(&items, false, &mut doors, never());
    let fut = turn.request(
      TestSvc,
      crate::Priority::Batch,
      Breaks(Arc::clone(&unwinding)),
    );
    drop(fut);
  }
  assert_eq!(
    doors
      .request_drops
      .load(std::sync::atomic::Ordering::SeqCst),
    0
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));

  // Case 2: polled once -> Pending, then dropped -> notes request_dropped once and discards safely.
  let mut doors = RequestDropCountingDoors {
    parks_left: 1,
    waker: waker.clone(),
    request_drops: std::sync::atomic::AtomicUsize::new(0),
  };
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  {
    let mut turn = AsyncTurn::<AsyncEmitting>::new(&items, false, &mut doors, never());
    let mut fut = pin!(turn.request(
      TestSvc,
      crate::Priority::Batch,
      Breaks(Arc::clone(&unwinding)),
    ));
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }
  assert_eq!(
    doors
      .request_drops
      .load(std::sync::atomic::Ordering::SeqCst),
    1
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));

  // Case 3: polled through Pending to Ready -> notes nothing on drop.
  let mut doors = RequestDropCountingDoors {
    parks_left: 1,
    waker: waker.clone(),
    request_drops: std::sync::atomic::AtomicUsize::new(0),
  };
  let unwinding = Arc::new(std::sync::atomic::AtomicBool::new(true));
  {
    let mut turn = AsyncTurn::<AsyncEmitting>::new(&items, false, &mut doors, never());
    let mut fut = pin!(turn.request(
      TestSvc,
      crate::Priority::Batch,
      Breaks(Arc::clone(&unwinding)),
    ));
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(matches!(
      fut.as_mut().poll(&mut cx),
      Poll::Ready(Err(RequestError::Unanswered(Unanswered::Withdrawn)))
    ));
  }
  assert_eq!(
    doors
      .request_drops
      .load(std::sync::atomic::Ordering::SeqCst),
    0
  );
  assert!(!unwinding.load(std::sync::atomic::Ordering::SeqCst));
}

#[test]
fn an_awaited_stop_reads_the_fence() {
  let (only, _) = kept(Kept::default());
  let (mut ledger, claims) = lent(vec![only]);
  let items = [1_u32];
  let mut harness = Harness::new();
  let stop = StopSignal::new(Waker::noop().clone());
  let heartbeat = Heartbeat::new();
  let mut doors = harness.doors(&mut ledger, &claims);
  let turn = AsyncTurn::<AsyncBody>::new(&items, false, &mut doors, Ends::new(&stop, &heartbeat));

  let mut stopping = pin!(turn.stopping());
  let mut cx = Context::from_waker(Waker::noop());
  assert_eq!(stopping.as_mut().poll(&mut cx), Poll::Pending);

  assert!(heartbeat.fence(heartbeat.read()));
  assert!(!stop.is_raised());
  assert_eq!(stopping.as_mut().poll(&mut cx), Poll::Ready(()));
}
