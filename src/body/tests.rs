use core::{
  convert::Infallible,
  task::{Context, Waker},
};

use super::*;
use crate::{
  AlreadySettled, EmitError, Fault, Pipelined,
  member::{CallEnd, Ended, Stepped},
  park::MemberWaker,
  pipelined,
  requests::RequestDrive,
  work::{Doors, Emit},
};

enum PrepareDoes {
  Ok(u32),
  Recoverable(u32),
  Fatal(u32),
  Panic,
}

enum AdvanceDoes {
  Ok,
  Recoverable(u32),
  Fatal(u32),
  Panic,
}

struct ProbeBody {
  prepare: PrepareDoes,
  advance: AdvanceDoes,
  seen_stream: Option<u64>,
  seen_prepared: Option<Result<u32, u32>>,
  seen_item: Option<u32>,
  seen_last: Option<bool>,
}

impl Pipelined for ProbeBody {
  type Item = u32;
  type Output = Infallible;
  type Answer = u32;
  type Fault = u32;
  type Stream = u64;
  type Prepared = u32;

  fn prepare(&mut self, item: &u32) -> Result<u32, Fault<u32>> {
    self.seen_item = Some(*item);
    match self.prepare {
      PrepareDoes::Ok(v) => Ok(v),
      PrepareDoes::Recoverable(f) => Err(Fault::Recoverable(f)),
      PrepareDoes::Fatal(f) => Err(Fault::Fatal(f)),
      PrepareDoes::Panic => panic!("prepare panicked"),
    }
  }

  fn advance(
    &mut self,
    stream: &mut u64,
    prepared: Result<u32, u32>,
    turn: &mut pipelined::Turn<'_, Self>,
  ) -> Result<(), Fault<u32>> {
    self.seen_stream = Some(*stream);
    *stream += 1;
    self.seen_prepared = Some(prepared);
    self.seen_item = Some(*turn.item());
    self.seen_last = Some(turn.is_last());
    match self.advance {
      AdvanceDoes::Ok => Ok(()),
      AdvanceDoes::Recoverable(f) => Err(Fault::Recoverable(f)),
      AdvanceDoes::Fatal(f) => Err(Fault::Fatal(f)),
      AdvanceDoes::Panic => panic!("advance panicked"),
    }
  }
}

struct EmptyDoors;

impl Doors<Infallible, u32> for EmptyDoors {
  fn is_answered(&self, _at: usize) -> bool {
    false
  }

  fn is_given_up(&self, _at: usize) -> bool {
    false
  }

  fn is_withdrawn(&self, _at: usize) -> bool {
    false
  }

  fn is_stopping(&self) -> bool {
    false
  }

  fn door_dropped(&self) {}

  fn request_dropped(&self) {}

  fn answer(&mut self, _at: usize, _answer: u32) -> Result<(), AlreadySettled<u32>> {
    Ok(())
  }

  fn emit_step(
    &mut self,
    _cx: &mut Context<'_>,
    _emit: &mut Emit<Infallible>,
  ) -> Stepped<Result<(), EmitError<Infallible>>> {
    Stepped::Done(Ok(()))
  }

  fn request_step(&mut self, _cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()> {
    request.finish_withdrawn();
    Stepped::Done(())
  }
}

/// What an `Ended::Returned` holds, whether wrapped in `Held` or held raw.
trait Returned<F> {
  fn into_result(self) -> Option<Result<(), Fault<F>>>;
}

impl<F> Returned<F> for Result<(), Fault<F>> {
  fn into_result(self) -> Option<Result<(), Fault<F>>> {
    Some(self)
  }
}

impl<F> Returned<F> for crate::held::Held<Result<(), Fault<F>>> {
  fn into_result(self) -> Option<Result<(), Fault<F>>> {
    self.into_inner()
  }
}

#[test]
fn a_stage_ends_as_its_body_says() {
  let member = MemberWaker::thread();
  let waker = Waker::from(std::sync::Arc::clone(&member));
  let mut doors = EmptyDoors;
  let items = [42_u32];

  // Prepare: Ok(7), Recoverable(1), Fatal(2), Panic.
  {
    let mut body = ProbeBody {
      prepare: PrepareDoes::Ok(7),
      advance: AdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let end = Stages::<ProbeBody>::call(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Prepare,
      },
      &mut doors,
      &member,
      &waker,
    );
    assert!(matches!(end, CallEnd::Made(Ok(7))));
    assert_eq!(body.seen_item, Some(42));
  }
  {
    let mut body = ProbeBody {
      prepare: PrepareDoes::Recoverable(1),
      advance: AdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let end = Stages::<ProbeBody>::call(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Prepare,
      },
      &mut doors,
      &member,
      &waker,
    );
    assert!(matches!(end, CallEnd::Made(Err(1))));
  }
  {
    let mut body = ProbeBody {
      prepare: PrepareDoes::Fatal(2),
      advance: AdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let end = Stages::<ProbeBody>::call(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Prepare,
      },
      &mut doors,
      &member,
      &waker,
    );
    match end {
      CallEnd::Ended(Ended::Returned(returned)) => {
        assert!(matches!(returned.into_result(), Some(Err(Fault::Fatal(2)))));
      }
      _ => panic!("fatal prepare must return Ended::Returned(Err(Fault::Fatal(2)))"),
    }
  }
  {
    let mut body = ProbeBody {
      prepare: PrepareDoes::Panic,
      advance: AdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let end = Stages::<ProbeBody>::call(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Prepare,
      },
      &mut doors,
      &member,
      &waker,
    );
    assert!(matches!(end, CallEnd::Ended(Ended::Panicked(_))));
  }

  // Advance: Ok, Recoverable, Fatal, Panic; verify stream, prepared value, item, and last flag.
  {
    let mut body = ProbeBody {
      prepare: PrepareDoes::Ok(0),
      advance: AdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let mut stream = 10_u64;
    let end = Stages::<ProbeBody>::call(
      &mut body,
      Call {
        items: &items,
        last: true,
        given: Given::Advance(&mut stream, Ok(7)),
      },
      &mut doors,
      &member,
      &waker,
    );
    match end {
      CallEnd::Ended(Ended::Returned(returned)) => {
        assert!(matches!(returned.into_result(), Some(Ok(()))));
      }
      _ => panic!("Ok advance must return Ended::Returned(Ok(()))"),
    }
    assert_eq!(body.seen_stream, Some(10));
    assert_eq!(stream, 11);
    assert_eq!(body.seen_prepared, Some(Ok(7)));
    assert_eq!(body.seen_item, Some(42));
    assert_eq!(body.seen_last, Some(true));
  }
  {
    let mut body = ProbeBody {
      prepare: PrepareDoes::Ok(0),
      advance: AdvanceDoes::Recoverable(3),
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let mut stream = 20_u64;
    let end = Stages::<ProbeBody>::call(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Advance(&mut stream, Err(1)),
      },
      &mut doors,
      &member,
      &waker,
    );
    match end {
      CallEnd::Ended(Ended::Returned(returned)) => {
        assert!(matches!(
          returned.into_result(),
          Some(Err(Fault::Recoverable(3)))
        ));
      }
      _ => panic!("Recoverable advance must return Ended::Returned(Err(Fault::Recoverable(3)))"),
    }
    assert_eq!(body.seen_stream, Some(20));
    assert_eq!(body.seen_prepared, Some(Err(1)));
    assert_eq!(body.seen_last, Some(false));
  }
  {
    let mut body = ProbeBody {
      prepare: PrepareDoes::Ok(0),
      advance: AdvanceDoes::Fatal(4),
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let mut stream = 30_u64;
    let end = Stages::<ProbeBody>::call(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Advance(&mut stream, Ok(9)),
      },
      &mut doors,
      &member,
      &waker,
    );
    match end {
      CallEnd::Ended(Ended::Returned(returned)) => {
        assert!(matches!(returned.into_result(), Some(Err(Fault::Fatal(4)))));
      }
      _ => panic!("Fatal advance must return Ended::Returned(Err(Fault::Fatal(4)))"),
    }
    assert_eq!(body.seen_prepared, Some(Ok(9)));
  }
  {
    let mut body = ProbeBody {
      prepare: PrepareDoes::Ok(0),
      advance: AdvanceDoes::Panic,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let mut stream = 40_u64;
    let end = Stages::<ProbeBody>::call(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Advance(&mut stream, Ok(11)),
      },
      &mut doors,
      &member,
      &waker,
    );
    assert!(matches!(end, CallEnd::Ended(Ended::Panicked(_))));
    assert_eq!(body.seen_prepared, Some(Ok(11)));
  }
}
