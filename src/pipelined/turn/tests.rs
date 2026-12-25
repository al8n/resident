use core::{
  cell::RefCell,
  task::{Context, Waker},
};

use super::*;
use crate::{
  Fault, Priority, Unanswered,
  member::Stepped,
  requests::RequestDrive,
  work::{Doors, Emit},
};

#[derive(Clone, Copy)]
struct ProbeSvc;

impl Service for ProbeSvc {
  type Request = u32;
  type Response = u32;
  type Error = &'static str;
  type Fault = &'static str;
  type Lane = Priority;
}

struct ProbeBody;

impl Calls<ProbeSvc> for ProbeBody {}

impl Pipelined for ProbeBody {
  type Item = u32;
  type Output = u64;
  type Answer = u32;
  type Fault = &'static str;
  type Stream = ();
  type Prepared = u32;

  fn prepare(&mut self, item: &u32) -> Result<u32, Fault<&'static str>> {
    Ok(*item)
  }

  fn advance(
    &mut self,
    _: &mut (),
    _: Result<u32, &'static str>,
    _: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<&'static str>> {
    Ok(())
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Noted {
  GivenUp(usize),
  Withdrawn(usize),
  Stopping,
  Emit(usize, u64),
  Request,
  Answer(usize, u32),
  GiveUpStream,
}

#[derive(Default)]
struct RecordingDoors {
  calls: RefCell<Vec<Noted>>,
}

impl Doors<u64, u32> for RecordingDoors {
  fn is_answered(&self, _at: usize) -> bool {
    false
  }

  fn is_given_up(&self, at: usize) -> bool {
    self.calls.borrow_mut().push(Noted::GivenUp(at));
    true
  }

  fn is_withdrawn(&self, at: usize) -> bool {
    self.calls.borrow_mut().push(Noted::Withdrawn(at));
    true
  }

  fn is_stopping(&self) -> bool {
    self.calls.borrow_mut().push(Noted::Stopping);
    true
  }

  fn door_dropped(&self) {}

  fn request_dropped(&self) {}

  fn answer(&mut self, at: usize, answer: u32) -> Result<(), AlreadySettled<u32>> {
    self.calls.borrow_mut().push(Noted::Answer(at, answer));
    Ok(())
  }

  fn give_up_stream(&mut self) {
    self.calls.borrow_mut().push(Noted::GiveUpStream);
  }

  fn emit_step(
    &mut self,
    _cx: &mut Context<'_>,
    emit: &mut Emit<u64>,
  ) -> Stepped<Result<(), EmitError<u64>>> {
    let output = emit.output.take().expect("emit carries its output");
    self.calls.borrow_mut().push(Noted::Emit(emit.at, output));
    Stepped::Done(Ok(()))
  }

  fn request_step(&mut self, _cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()> {
    self.calls.borrow_mut().push(Noted::Request);
    request.finish_withdrawn();
    Stepped::Done(())
  }
}

#[test]
fn a_turn_works_through_its_items_doors() {
  let item = 77_u32;
  let member = MemberWaker::thread();
  let waker = Waker::from(std::sync::Arc::clone(&member));
  let mut doors = RecordingDoors::default();

  {
    let mut turn = Turn::<ProbeBody>::new(&item, true, &mut doors, &member, &waker);
    assert_eq!(*turn.item(), 77);
    assert!(turn.is_last());
    assert!(turn.is_given_up());
    assert!(turn.is_withdrawn());
    assert!(turn.is_stopping());
    assert!(turn.emit(99).is_ok());
    assert!(matches!(
      turn.request(ProbeSvc, Priority::Batch, 5),
      Err(RequestError::Unanswered(Unanswered::Withdrawn))
    ));
    assert!(turn.answer(88).is_ok());
    turn.give_up_stream();
  }

  assert_eq!(
    *doors.calls.borrow(),
    [
      Noted::GivenUp(0),
      Noted::Withdrawn(0),
      Noted::Stopping,
      Noted::Emit(0, 99),
      Noted::Request,
      Noted::Answer(0, 88),
      Noted::GiveUpStream,
    ]
  );
}
