use core::{
  convert::Infallible,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use super::*;
use crate::{
  AlreadySettled, AsyncPipelined, EmitError, Fault, Pipelined,
  cell::{DownstreamCell, LateMarks},
  driver::Record,
  heartbeat::{Beat, Heartbeat},
  held::Held,
  member::{CallEnd, Cleanup, Downward, Ended, Stepped},
  park::MemberWaker,
  pipelined,
  requests::{GenRequestCell, RequestDrive},
  stop::{Ends, StopSignal},
  sync::AtomicBool,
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

enum AsyncPrepareDoes {
  Ok(u32),
  Recoverable(u32),
  Fatal(u32),
  PanicOnCall,
  PanicOnPoll,
  DropPanic(u32),
}

enum AsyncAdvanceDoes {
  Ok,
  Recoverable(u32),
  Fatal(u32),
  PanicOnCall,
  PanicOnPoll,
  DropPanic,
}

enum StageFuture<T> {
  Ready(Option<T>),
  PanicOnPoll,
  DropPanic(Option<T>),
}

impl<T: Unpin> Future for StageFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<T> {
    match self.get_mut() {
      Self::Ready(val) | Self::DropPanic(val) => {
        Poll::Ready(val.take().expect("stage future polled once"))
      }
      Self::PanicOnPoll => panic!("stage future panicked on poll"),
    }
  }
}

impl<T> Drop for StageFuture<T> {
  fn drop(&mut self) {
    if matches!(self, Self::DropPanic(_)) {
      panic!("stage future panicked in drop");
    }
  }
}

struct AsyncProbeBody {
  prepare: AsyncPrepareDoes,
  advance: AsyncAdvanceDoes,
  seen_stream: Option<u64>,
  seen_prepared: Option<Result<u32, u32>>,
  seen_item: Option<u32>,
  seen_last: Option<bool>,
}

impl AsyncPipelined for AsyncProbeBody {
  type Item = u32;
  type Output = Infallible;
  type Answer = u32;
  type Fault = u32;
  type Stream = u64;
  type Prepared = u32;

  fn prepare(&mut self, item: &u32) -> impl Future<Output = Result<u32, Fault<u32>>> + Send {
    self.seen_item = Some(*item);
    match self.prepare {
      AsyncPrepareDoes::Ok(v) => StageFuture::Ready(Some(Ok(v))),
      AsyncPrepareDoes::Recoverable(f) => StageFuture::Ready(Some(Err(Fault::Recoverable(f)))),
      AsyncPrepareDoes::Fatal(f) => StageFuture::Ready(Some(Err(Fault::Fatal(f)))),
      AsyncPrepareDoes::PanicOnCall => panic!("prepare panicked on call"),
      AsyncPrepareDoes::PanicOnPoll => StageFuture::PanicOnPoll,
      AsyncPrepareDoes::DropPanic(v) => StageFuture::DropPanic(Some(Ok(v))),
    }
  }

  fn advance(
    &mut self,
    stream: &mut u64,
    prepared: Result<u32, u32>,
    turn: &mut pipelined::AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<u32>>> + Send {
    self.seen_stream = Some(*stream);
    *stream += 1;
    self.seen_prepared = Some(prepared);
    self.seen_item = Some(*turn.item());
    self.seen_last = Some(turn.is_last());
    match self.advance {
      AsyncAdvanceDoes::Ok => StageFuture::Ready(Some(Ok(()))),
      AsyncAdvanceDoes::Recoverable(f) => StageFuture::Ready(Some(Err(Fault::Recoverable(f)))),
      AsyncAdvanceDoes::Fatal(f) => StageFuture::Ready(Some(Err(Fault::Fatal(f)))),
      AsyncAdvanceDoes::PanicOnCall => panic!("advance panicked on call"),
      AsyncAdvanceDoes::PanicOnPoll => StageFuture::PanicOnPoll,
      AsyncAdvanceDoes::DropPanic => StageFuture::DropPanic(Some(Ok(()))),
    }
  }
}

fn poll_stage(
  body: &mut AsyncProbeBody,
  call: Call<'_, u32, u64, Result<u32, u32>>,
) -> CallEnd<u32, Result<u32, u32>> {
  let heartbeat = Heartbeat::new();
  let beat = Beat::new();
  let cell = DownstreamCell::<(), ()>::new();
  let late = LateMarks::<()>::new();
  let (record, _token) = Record::new();
  let flusher = Waker::noop().clone();
  let dropped = AtomicBool::new(false);
  let vacated = AtomicBool::new(false);
  let request = GenRequestCell::new();
  let request_dropped = AtomicBool::new(false);
  let stop = StopSignal::new(Waker::noop().clone());
  let observer: Held<std::sync::Arc<dyn Observer>> = Held::new(std::sync::Arc::new(()));
  let way = Downward {
    cell: &cell,
    late: &late,
    flusher: &flusher,
    record: &record,
    by: None,
  };
  let cleanup = Cleanup::new(
    &heartbeat,
    &beat,
    way,
    &dropped,
    &vacated,
    &request,
    &request_dropped,
  );
  let around = Around {
    cleanup,
    ends: Ends::new(&stop, &heartbeat),
    observer: &observer,
  };
  let mut doors = EmptyDoors;
  let mut fut = pin!(Stages::<AsyncProbeBody>::call(
    body, call, &mut doors, around
  ));
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(end) => end,
    Poll::Pending => panic!("stage call future must resolve on first poll"),
  }
}

#[test]
fn an_awaited_stage_ends_as_its_body_says() {
  let items = [42_u32];

  // Prepare: Ok(7), Recoverable(1), Fatal(2), PanicOnCall, PanicOnPoll.
  {
    let mut body = AsyncProbeBody {
      prepare: AsyncPrepareDoes::Ok(7),
      advance: AsyncAdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Prepare,
      },
    );
    assert!(matches!(end, CallEnd::Made(Ok(7))));
    assert_eq!(body.seen_item, Some(42));
  }
  {
    let mut body = AsyncProbeBody {
      prepare: AsyncPrepareDoes::Recoverable(1),
      advance: AsyncAdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Prepare,
      },
    );
    assert!(matches!(end, CallEnd::Made(Err(1))));
  }
  {
    let mut body = AsyncProbeBody {
      prepare: AsyncPrepareDoes::Fatal(2),
      advance: AsyncAdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Prepare,
      },
    );
    match end {
      CallEnd::Ended(Ended::Returned(returned)) => {
        assert!(matches!(returned.into_result(), Some(Err(Fault::Fatal(2)))));
      }
      _ => panic!("fatal prepare must return Ended::Returned(Err(Fault::Fatal(2)))"),
    }
  }
  for prepare in [AsyncPrepareDoes::PanicOnCall, AsyncPrepareDoes::PanicOnPoll] {
    let mut body = AsyncProbeBody {
      prepare,
      advance: AsyncAdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Prepare,
      },
    );
    assert!(matches!(end, CallEnd::Ended(Ended::Panicked(_))));
  }

  // Advance: Ok, Recoverable(3), Fatal(4), PanicOnCall, PanicOnPoll.
  {
    let mut body = AsyncProbeBody {
      prepare: AsyncPrepareDoes::Ok(0),
      advance: AsyncAdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let mut stream = 10_u64;
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: true,
        given: Given::Advance(&mut stream, Ok(7)),
      },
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
    let mut body = AsyncProbeBody {
      prepare: AsyncPrepareDoes::Ok(0),
      advance: AsyncAdvanceDoes::Recoverable(3),
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let mut stream = 20_u64;
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Advance(&mut stream, Err(1)),
      },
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
    let mut body = AsyncProbeBody {
      prepare: AsyncPrepareDoes::Ok(0),
      advance: AsyncAdvanceDoes::Fatal(4),
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let mut stream = 30_u64;
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Advance(&mut stream, Ok(9)),
      },
    );
    match end {
      CallEnd::Ended(Ended::Returned(returned)) => {
        assert!(matches!(returned.into_result(), Some(Err(Fault::Fatal(4)))));
      }
      _ => panic!("Fatal advance must return Ended::Returned(Err(Fault::Fatal(4)))"),
    }
    assert_eq!(body.seen_prepared, Some(Ok(9)));
  }
  for advance in [AsyncAdvanceDoes::PanicOnCall, AsyncAdvanceDoes::PanicOnPoll] {
    let mut body = AsyncProbeBody {
      prepare: AsyncPrepareDoes::Ok(0),
      advance,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let mut stream = 40_u64;
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Advance(&mut stream, Ok(11)),
      },
    );
    assert!(matches!(end, CallEnd::Ended(Ended::Panicked(_))));
    assert_eq!(body.seen_prepared, Some(Ok(11)));
  }
}

#[test]
fn a_stages_future_that_panics_in_its_drop_costs_nothing() {
  let items = [42_u32];

  // Prepare returns Ok(7) from a future whose Drop panics.
  {
    let mut body = AsyncProbeBody {
      prepare: AsyncPrepareDoes::DropPanic(7),
      advance: AsyncAdvanceDoes::Ok,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Prepare,
      },
    );
    assert!(
      matches!(end, CallEnd::Made(Ok(7))),
      "prepare's drop panic must not cost its Ok(7) answer"
    );
  }

  // Advance returns Ok(()) from a future whose Drop panics.
  {
    let mut body = AsyncProbeBody {
      prepare: AsyncPrepareDoes::Ok(0),
      advance: AsyncAdvanceDoes::DropPanic,
      seen_stream: None,
      seen_prepared: None,
      seen_item: None,
      seen_last: None,
    };
    let mut stream = 10_u64;
    let end = poll_stage(
      &mut body,
      Call {
        items: &items,
        last: false,
        given: Given::Advance(&mut stream, Ok(7)),
      },
    );
    match end {
      CallEnd::Ended(Ended::Returned(returned)) => {
        assert!(matches!(returned.into_result(), Some(Ok(()))));
      }
      _ => panic!("advance's drop panic must not cost its Ok(()) answer"),
    }
  }
}
