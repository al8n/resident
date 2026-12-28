use super::*;
use crate::Priority;

/// Value with no `Clone` or `Debug` to check minimal bounds on `Reply` and `Requests`.
struct Opaque(u32);

#[test]
fn reply_claim_origin_withdrawal_and_settle() {
  let (reply, mut rx) = Reply::<Opaque, &'static str, &'static str>::pair();
  assert_eq!(reply.origin(), ());
  assert!(!reply.is_withdrawn());
  let debug = format!("{reply:?}");
  assert!(debug.contains("Reply"), "unexpected debug text: {debug}");
  reply.settle(Outcome::Answered(Ok(Opaque(42))));
  let received = rx
    .try_recv()
    .expect("settled reply should be readable")
    .expect("oneshot should carry the settled outcome");
  let value = outcome_to_request(Ok(received)).expect("ok answer should yield Ok");
  assert_eq!(value.0, 42);

  let (reply, mut rx) = Reply::<u32, &'static str, &'static str>::pair();
  reply.settle(Outcome::Answered(Err("nope")));
  let received = rx
    .try_recv()
    .expect("settled reply should be readable")
    .expect("oneshot should carry the settled outcome");
  assert!(matches!(
    outcome_to_request(Ok(received)),
    Err(RequestError::Failed("nope"))
  ));

  let (reply, mut rx) = Reply::<u32, &'static str, &'static str>::pair();
  reply.settle(Outcome::Unanswered(Unanswered::Forgotten));
  let received = rx
    .try_recv()
    .expect("settled reply should be readable")
    .expect("oneshot should carry the settled outcome");
  assert!(matches!(
    outcome_to_request(Ok(received)),
    Err(RequestError::Unanswered(Unanswered::Forgotten))
  ));

  let (reply, rx) = Reply::<u32, &'static str, &'static str>::pair();
  drop(rx);
  assert!(reply.is_withdrawn());
  reply.settle(Outcome::Answered(Ok(7)));

  let (reply, mut rx) = Reply::<u32, &'static str, &'static str>::pair();
  drop(reply);
  assert!(matches!(
    outcome_to_request::<u32, &'static str, &'static str>(Err(oneshot::Canceled)),
    Err(RequestError::Unanswered(Unanswered::Dropped))
  ));
  assert!(rx.try_recv().is_err());
}

#[test]
fn parts_preserves_unwind_safety_auto_traits() {
  fn assert_unwind_safe<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}

  assert_unwind_safe::<ErasedServiceHandle>();
  assert_unwind_safe::<ServiceCellBuilder>();
  #[cfg(not(feature = "test-util"))]
  assert_unwind_safe::<crate::Parts<(), (), ()>>();
}

#[cfg(not(loom))]
#[test]
fn reply_settle_waker_panic_with_concurrent_cancel_does_not_abort() {
  use std::sync::{
    Arc as StdArc,
    atomic::{AtomicBool, Ordering},
  };
  use std::task::Wake;

  struct PanicDropResp {
    dropped_while_panicking: StdArc<AtomicBool>,
  }

  impl Drop for PanicDropResp {
    fn drop(&mut self) {
      if std::thread::panicking() {
        self.dropped_while_panicking.store(true, Ordering::SeqCst);
      }
      panic!("response destructor panicked");
    }
  }

  struct CancelAndPanicWaker {
    half: Mutex<Option<ReplyHalf<PanicDropResp, &'static str, &'static str>>>,
  }

  impl Wake for CancelAndPanicWaker {
    fn wake(self: StdArc<Self>) {
      let half = lock(&self.half).take();
      drop(half);
      panic!("reply waker panicked");
    }

    fn wake_by_ref(self: &StdArc<Self>) {
      let half = lock(&self.half).take();
      drop(half);
      panic!("reply waker panicked");
    }
  }

  let (reply, mut half) = Reply::<PanicDropResp, &'static str, &'static str>::pair();
  let wake_state = StdArc::new(CancelAndPanicWaker {
    half: Mutex::new(None),
  });
  let waker = Waker::from(StdArc::clone(&wake_state));
  let mut cx = Context::from_waker(&waker);
  assert!(half.poll_slot(&mut cx).is_pending());
  *lock(&wake_state.half) = Some(half);
  drop(waker);

  let dropped_while_panicking = StdArc::new(AtomicBool::new(false));
  let resp = PanicDropResp {
    dropped_while_panicking: StdArc::clone(&dropped_while_panicking),
  };
  let result = catch_unwind(AssertUnwindSafe(move || {
    reply.settle(Outcome::Answered(Ok(resp)));
  }));
  assert!(result.is_err(), "waker panic must still propagate");
  assert!(
    !dropped_while_panicking.load(Ordering::SeqCst),
    "buffered response must not drop while unwinding"
  );
}

#[cfg(not(loom))]
#[test]
fn held_oneshot_poll_waker_panic_releases_receiver_before_unwinding() {
  use std::sync::Arc as StdArc;
  use std::task::Wake;

  struct PanicOnDropWaker;

  #[expect(
    clippy::manual_noop_waker,
    reason = "test needs a custom Drop that panics when replaced"
  )]
  impl Wake for PanicOnDropWaker {
    fn wake(self: StdArc<Self>) {}
  }

  impl Drop for PanicOnDropWaker {
    fn drop(&mut self) {
      panic!("replaced waker drop panicked");
    }
  }

  let (reply, half) = Reply::<u32, &'static str, &'static str>::pair();
  let mut fut = HeldOneshot { half: Some(half) };
  {
    let waker = Waker::from(StdArc::new(PanicOnDropWaker));
    let mut cx = Context::from_waker(&waker);
    assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
  }

  // Replacing the registered waker drops `PanicOnDropWaker` and panics inside `Receiver::poll`;
  // `HeldOneshot` must release the receiver outside the unwind and preserve the original panic.
  let result = catch_unwind(AssertUnwindSafe(|| {
    let noop = Waker::noop();
    let mut cx = Context::from_waker(noop);
    let _ = Pin::new(&mut fut).poll(&mut cx);
  }));
  let payload = result.expect_err("replaced waker drop panic must propagate");
  assert_eq!(
    crate::claim::message(&*payload).as_str(),
    "replaced waker drop panicked"
  );
  assert!(
    reply.is_withdrawn(),
    "receiver must be dropped before propagating the waker panic"
  );
}

#[test]
fn a_parked_reply_is_withdrawn_before_it_is_dropped() {
  // Unanswered: its service reads the request withdrawn, and a later answer is dropped where it is
  // made.
  let (reply, half) = Reply::<u32, &'static str, &'static str>::pair();
  let mut parked = OneshotReply { half };
  parked.half.withdraw(&mut Vec::new());
  assert!(reply.is_withdrawn());
  reply.settle(Outcome::Answered(Ok(7)));
  assert!(parked.half.take_outcome().is_none());

  // Answered before: the answer rests in the half, for whoever drops it.
  let (reply, half) = Reply::<u32, &'static str, &'static str>::pair();
  let mut parked = OneshotReply { half };
  reply.settle(Outcome::Answered(Ok(7)));
  parked.half.withdraw(&mut Vec::new());
  assert!(parked.half.take_outcome().is_some());
}

#[cfg(not(loom))]
#[test]
fn cancelling_pending_reply_with_panicking_waker_does_not_unwind() {
  use std::sync::Arc as StdArc;
  use std::task::Wake;

  struct PanicOnDropWaker;

  #[expect(
    clippy::manual_noop_waker,
    reason = "test needs a custom Drop that panics when the receiver drops"
  )]
  impl Wake for PanicOnDropWaker {
    fn wake(self: StdArc<Self>) {}
  }

  impl Drop for PanicOnDropWaker {
    fn drop(&mut self) {
      panic!("retained waker drop panicked on cancel");
    }
  }

  let (reply, half) = Reply::<u32, &'static str, &'static str>::pair();
  let mut fut = HeldOneshot { half: Some(half) };
  {
    let waker = Waker::from(StdArc::new(PanicOnDropWaker));
    let mut cx = Context::from_waker(&waker);
    assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
  }
  // Dropping the pending future directly must catch the retained waker's Drop panic cleanly.
  drop(fut);
  assert!(reply.is_withdrawn());
}

/// Each of a service's two names stands for the type with that service's own types, each in its
/// place.
#[test]
fn a_service_names_its_handle_and_its_claims() {
  #[derive(Clone, Copy)]
  struct Named;

  impl Service for Named {
    type Request = u8;
    type Response = u16;
    type Error = u32;
    type Fault = u64;
    type Lane = Priority;
  }

  assert_eq!(
    TypeId::of::<ServiceRequests<Named>>(),
    TypeId::of::<Requests<u8, u16, u32, u64, Priority>>()
  );
  assert_eq!(
    TypeId::of::<ServiceReply<Named>>(),
    TypeId::of::<Reply<u16, u32, u64>>()
  );
}

#[test]
fn requests_call_future_is_send() {
  fn assert_send<T: Send>(_: &T) {}

  fn check(requests: &Requests<Opaque, Opaque, Opaque, Opaque, Priority>) {
    let debug = format!("{requests:?}");
    let _ = debug;
    let cloned = requests.clone();
    let _ = cloned;
    let fut = requests.call(Priority::Batch, Opaque(1));
    assert_send(&fut);
  }

  let _ = check;
}

#[cfg(not(loom))]
mod live {
  use core::{convert::Infallible, num::NonZeroUsize, time::Duration};

  use agnostic_lite::tokio::TokioRuntime;
  use fairlane::LaneOptions;

  use super::*;
  use crate::{
    Build, Deadline, Fault, Limit, Machine, Member, Parts, Shutdown, TeamOptions, Turn, Unbuilt,
    Width, Work, pooled,
  };

  enum EchoReq {
    Add(u32),
    Fail(&'static str),
    Forget,
    WaitWithdraw {
      entered: Mutex<Option<oneshot::Sender<()>>>,
      saw_withdrawn: Mutex<Option<oneshot::Sender<()>>>,
    },
  }

  struct EchoBuild;

  struct EchoWork;

  impl Build for EchoBuild {
    type State = EchoWork;
    type Error = Infallible;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      Ok(EchoWork)
    }
  }

  impl Work for EchoWork {
    type Item = EchoReq;
    type Output = Infallible;
    type Answer = Result<u32, &'static str>;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _: &mut Self::Stream,
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      for (at, item) in turn.items().iter().enumerate() {
        match item {
          EchoReq::Add(n) => {
            let _ = turn.answer(at, Ok(n.saturating_add(1)));
          }
          EchoReq::Fail(msg) => {
            let _ = turn.answer(at, Err(*msg));
          }
          EchoReq::Forget => {}
          EchoReq::WaitWithdraw {
            entered,
            saw_withdrawn,
          } => {
            if let Some(tx) = entered
              .lock()
              .unwrap_or_else(PoisonError::into_inner)
              .take()
            {
              let _ = tx.send(());
            }
            while !turn.is_withdrawn(at) && !turn.is_stopping() {
              std::thread::sleep(Duration::from_millis(2));
            }
            if turn.is_withdrawn(at)
              && let Some(tx) = saw_withdrawn
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
              let _ = tx.send(());
            }
          }
        }
      }
      Ok(())
    }
  }

  /// The echo team, as a service.
  #[derive(Clone, Copy)]
  struct Echo;

  impl Service for Echo {
    type Request = EchoReq;
    type Response = u32;
    type Error = &'static str;
    type Fault = &'static str;
    type Lane = Priority;
  }

  async fn launch_echo() -> (crate::Team, ServiceRequests<Echo>) {
    let lanes = fairlane::Options::<Priority>::from_fn(|_| {
      LaneOptions::new(NonZeroUsize::new(8).expect("non-zero"))
    });
    let team = TeamOptions::new(
      "echo",
      Width::Fixed(NonZeroUsize::MIN),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(20));
    let resolved = pooled::Options::new(team, lanes)
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");
    let (team, producer) = pooled::threads::<_, _, ServiceReply<Echo>, _, _, _>(
      TokioRuntime,
      resolved,
      Parts::new(EchoBuild, (), ()),
    )
    .await
    .expect("echo service launches")
    .into_parts();
    (team, Requests::over(producer))
  }

  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  #[cfg_attr(miri, ignore)]
  async fn requests_call_ok_failed_unanswered_and_dropped_withdraws() {
    let (service, requests) = launch_echo().await;

    let ok = requests
      .call(Priority::Batch, EchoReq::Add(41))
      .await
      .expect("add succeeds");
    assert_eq!(ok, 42);

    let failed = requests.call(Priority::Batch, EchoReq::Fail("bad")).await;
    assert!(matches!(failed, Err(RequestError::Failed("bad"))));

    let forgotten = requests.call(Priority::Batch, EchoReq::Forget).await;
    assert!(matches!(
      forgotten,
      Err(RequestError::Unanswered(Unanswered::Forgotten))
    ));

    let (entered_tx, entered_rx) = oneshot::channel();
    let (withdrawn_tx, withdrawn_rx) = oneshot::channel();
    let caller = requests.clone();
    let task = tokio::spawn(async move {
      let _ = caller
        .call(
          Priority::Batch,
          EchoReq::WaitWithdraw {
            entered: Mutex::new(Some(entered_tx)),
            saw_withdrawn: Mutex::new(Some(withdrawn_tx)),
          },
        )
        .await;
    });
    tokio::time::timeout(Duration::from_secs(5), entered_rx)
      .await
      .expect("service member entered work in time")
      .expect("entered signal sent");
    task.abort();
    let _ = task.await;
    tokio::time::timeout(Duration::from_secs(5), withdrawn_rx)
      .await
      .expect("service member observed withdrawal in time")
      .expect("withdrawn signal sent");

    drop(requests);
    let report = service
      .shutdown(Shutdown::Graceful(Deadline::after(Duration::from_secs(5))))
      .await;
    assert_eq!(report.detached(), 0);
  }

  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  #[cfg_attr(miri, ignore)]
  async fn requests_call_blocking_on_non_member_thread() {
    let (service, requests) = launch_echo().await;
    let handle = std::thread::spawn(move || {
      requests
        .call_blocking(Priority::Batch, EchoReq::Add(99))
        .expect("blocking call succeeds")
    });
    let answer = tokio::task::spawn_blocking(move || handle.join().expect("thread joins"))
      .await
      .expect("blocking join");
    assert_eq!(answer, 100);

    let report = service
      .shutdown(Shutdown::Graceful(Deadline::after(Duration::from_secs(5))))
      .await;
    assert_eq!(report.detached(), 0);
  }

  #[cfg(debug_assertions)]
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  #[cfg_attr(miri, ignore)]
  async fn requests_call_blocking_panics_on_member_thread_in_debug() {
    struct PanicDropReq;

    impl Drop for PanicDropReq {
      fn drop(&mut self) {
        panic!("unsent request destructor panicked");
      }
    }

    struct PanicSvcBuild;
    struct PanicSvcWork;

    impl Build for PanicSvcBuild {
      type State = PanicSvcWork;
      type Error = Infallible;

      fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
        Ok(PanicSvcWork)
      }
    }

    impl Work for PanicSvcWork {
      type Item = PanicDropReq;
      type Output = Infallible;
      type Answer = Result<u32, &'static str>;
      type Fault = &'static str;
      type Stream = ();

      fn work(
        &mut self,
        _: &mut Self::Stream,
        _: &mut Turn<'_, Self>,
      ) -> Result<(), Fault<Self::Fault>> {
        Ok(())
      }
    }

    struct CallerBuild(Requests<PanicDropReq, u32, &'static str, &'static str, Priority>);
    struct CallerWork(Requests<PanicDropReq, u32, &'static str, &'static str, Priority>);

    impl Build for CallerBuild {
      type State = CallerWork;
      type Error = Infallible;

      fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
        Ok(CallerWork(self.0.clone()))
      }
    }

    impl Work for CallerWork {
      type Item = ();
      type Output = Infallible;
      type Answer = Result<String, &'static str>;
      type Fault = &'static str;
      type Stream = ();

      fn work(
        &mut self,
        _: &mut Self::Stream,
        turn: &mut Turn<'_, Self>,
      ) -> Result<(), Fault<Self::Fault>> {
        let caught = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
          let _ = self.0.call_blocking(Priority::Batch, PanicDropReq);
        }));
        let answer = match caught {
          Ok(()) => Err("call_blocking did not panic on member thread"),
          Err(payload) => Ok(crate::claim::message(&*payload).as_str().to_owned()),
        };
        let _ = turn.answer(0, answer);
        Ok(())
      }
    }

    let svc_lanes = fairlane::Options::<Priority>::from_fn(|_| {
      LaneOptions::new(NonZeroUsize::new(4).expect("non-zero"))
    });
    let svc_team_opts = TeamOptions::new(
      "panic-drop-svc",
      Width::Fixed(NonZeroUsize::MIN),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(20));
    let svc_resolved = pooled::Options::new(svc_team_opts, svc_lanes)
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("service options resolve");
    let (service, svc_prod) = pooled::threads(
      TokioRuntime,
      svc_resolved,
      Parts::new(PanicSvcBuild, (), ()),
    )
    .await
    .expect("service launches")
    .into_parts();
    let requests = Requests::over(svc_prod);
    let lanes = fairlane::Options::<Priority>::from_fn(|_| {
      LaneOptions::new(NonZeroUsize::new(4).expect("non-zero"))
    });
    let team = TeamOptions::new(
      "caller",
      Width::Fixed(NonZeroUsize::MIN),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(20));
    let resolved = pooled::Options::new(team, lanes)
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");
    let (caller_team, caller_producer) = pooled::threads(
      TokioRuntime,
      resolved,
      Parts::new(CallerBuild(requests), (), ()),
    )
    .await
    .expect("caller launches")
    .into_parts();

    let caller_req = Requests::over(caller_producer);
    let panic_msg = caller_req
      .call(Priority::Batch, ())
      .await
      .expect("caller member caught debug_assert panic");
    assert!(
      panic_msg.contains("Turn::request"),
      "unexpected panic message: {panic_msg}"
    );

    drop(caller_req);
    let caller_report = caller_team
      .shutdown(Shutdown::Graceful(Deadline::after(Duration::from_secs(5))))
      .await;
    assert_eq!(caller_report.detached(), 0);

    let service_report = service
      .shutdown(Shutdown::Graceful(Deadline::after(Duration::from_secs(5))))
      .await;
    assert_eq!(service_report.detached(), 0);
  }

  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  #[cfg_attr(miri, ignore)]
  async fn requests_call_reserve_waker_panic_drops_request_outside_unwind() {
    use core::pin::pin;
    use std::sync::{
      Arc as StdArc,
      atomic::{AtomicBool, Ordering},
    };
    use std::task::Wake;

    struct TrackDropReq {
      dropped: StdArc<AtomicBool>,
      dropped_while_panicking: StdArc<AtomicBool>,
    }

    impl Drop for TrackDropReq {
      fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
        if std::thread::panicking() {
          self.dropped_while_panicking.store(true, Ordering::SeqCst);
        }
      }
    }

    struct PanicOnDropWaker;

    #[expect(
      clippy::manual_noop_waker,
      reason = "test needs a custom Drop that panics when replaced"
    )]
    impl Wake for PanicOnDropWaker {
      fn wake(self: StdArc<Self>) {}
    }

    impl Drop for PanicOnDropWaker {
      fn drop(&mut self) {
        panic!("reserve replaced waker drop panicked");
      }
    }

    struct TrackSvcBuild;
    struct TrackSvcWork;

    impl Build for TrackSvcBuild {
      type State = TrackSvcWork;
      type Error = Infallible;

      fn build(&self, _: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
        Ok(TrackSvcWork)
      }
    }

    impl Work for TrackSvcWork {
      type Item = TrackDropReq;
      type Output = Infallible;
      type Answer = Result<u32, &'static str>;
      type Fault = &'static str;
      type Stream = ();

      fn work(
        &mut self,
        _: &mut Self::Stream,
        turn: &mut Turn<'_, Self>,
      ) -> Result<(), Fault<Self::Fault>> {
        for at in 0..turn.items().len() {
          let _ = turn.answer(at, Ok(1));
        }
        Ok(())
      }
    }

    let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(NonZeroUsize::MIN));
    let team_opts = TeamOptions::new(
      "track-drop-svc",
      Width::Fixed(NonZeroUsize::MIN),
      Limit::Unlimited,
      Limit::Unlimited,
    )
    .with_sample_period(Duration::from_millis(20));
    let resolved = pooled::Options::new(team_opts, lanes)
      .resolve(&Machine::with_cores(NonZeroUsize::MIN))
      .expect("options resolve");
    let (service, producer) =
      pooled::threads(TokioRuntime, resolved, Parts::new(TrackSvcBuild, (), ()))
        .await
        .expect("service launches")
        .into_parts();

    // Fill the single lane slot so `Requests::call` parks inside `HeldReserve`.
    let held_permit = producer
      .reserve_owned(Priority::Batch)
      .await
      .expect("single slot available");
    let requests = Requests::over(producer);

    let dropped = StdArc::new(AtomicBool::new(false));
    let dropped_while_panicking = StdArc::new(AtomicBool::new(false));
    let req = TrackDropReq {
      dropped: StdArc::clone(&dropped),
      dropped_while_panicking: StdArc::clone(&dropped_while_panicking),
    };
    let mut call_fut = pin!(requests.call(Priority::Batch, req));
    {
      let waker = Waker::from(StdArc::new(PanicOnDropWaker));
      let mut cx = Context::from_waker(&waker);
      assert!(call_fut.as_mut().poll(&mut cx).is_pending());
    }

    let result = catch_unwind(AssertUnwindSafe(|| {
      let noop = Waker::noop();
      let mut cx = Context::from_waker(noop);
      let _ = call_fut.as_mut().poll(&mut cx);
    }));
    assert!(result.is_err(), "reserve waker panic must propagate");
    assert!(
      dropped.load(Ordering::SeqCst),
      "unsent request must be dropped before resuming reserve waker panic"
    );
    assert!(
      !dropped_while_panicking.load(Ordering::SeqCst),
      "unsent request must drop outside unwind before resuming reserve waker panic"
    );

    drop(held_permit);
    drop(requests);
    let report = service
      .shutdown(Shutdown::Graceful(Deadline::after(Duration::from_secs(5))))
      .await;
    assert_eq!(report.detached(), 0);
  }
}
