//! A simulated service beside the `Sim`'s team: a real `fairlane` channel over `SimClock` whose
//! producer count tracks every live handle in the team's [`ServiceCell`] and every parked reserve
//! in any generation's [`RequestCell`](crate::requests::RequestCell).

use core::{
  future::Future,
  num::NonZeroUsize,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::sync::{
  Arc,
  atomic::{AtomicUsize, Ordering},
};

use fairlane::{
  Elapsed, FirstOf, LaneOptions, OwnedPermit, PassLimit, Quota, Receiver, ReserveOwned, SendError,
  Sender,
};
use futures_channel::oneshot;

use super::stand::SimClock;
use crate::{
  CallbackKind, Outcome, Priority, Refused, RequestError, Service, Stopping, Unanswered,
  claim::{discard, let_go},
  member::Caught,
  requests::{
    ReleaseReserve, ReplyImpl, RequestOutcome, ReserveImpl, ReservePoll, ServiceHandle,
    StartedReply, StartedReserve,
  },
};

/// Declared service key used by the simulator.
#[derive(Debug, Clone, Copy)]
pub(super) struct SimSvc;

impl Service for SimSvc {
  type Request = u64;
  type Response = u64;
  type Error = &'static str;
  type Fault = &'static str;
  type Lane = Priority;
}

/// Service key never handed into the simulator's `ServiceCell`.
#[derive(Debug, Clone, Copy)]
pub(super) struct UndeclaredSvc;

impl Service for UndeclaredSvc {
  type Request = u64;
  type Response = u64;
  type Error = &'static str;
  type Fault = &'static str;
  type Lane = Priority;
}

/// One request delivered over the simulated service's channel.
type SimReq = (
  u64,
  oneshot::Sender<Outcome<Result<u64, &'static str>, &'static str>>,
);

/// Policy for the simulated service's channel.
type SimServicePolicy = FirstOf<PassLimit<Priority>, Elapsed<Priority, SimClock>>;

/// A simulated service sitting beside the team under test.
pub(super) struct SimService {
  tx: Sender<SimReq, Priority, SimServicePolicy>,
  rx: Receiver<SimReq, Priority, SimServicePolicy>,
  producers: Arc<AtomicUsize>,
  held_permits: Vec<OwnedPermit<SimReq, Priority, SimServicePolicy>>,
  hold_serving: bool,
  served: Vec<u64>,
}

impl SimService {
  /// Creates a simulated service with `capacity` slots per lane, returning the service actor and
  /// the handle to place inside the team's [`ServiceCell`](crate::requests::ServiceCell).
  pub(super) fn new(capacity: usize, clock: SimClock) -> (Self, SimServiceHandle) {
    let cap = NonZeroUsize::new(capacity).expect("service capacity must be non-zero");
    let options = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(cap));
    let policy = FirstOf::new(
      PassLimit::default(),
      Elapsed::with_clock(fairlane::DEFAULT_MAX_WAIT, clock),
    );
    let (tx, rx) = fairlane::channel_with(options, policy).expect("sim service channel builds");
    let producers = Arc::new(AtomicUsize::new(1));
    let handle = SimServiceHandle {
      tx: tx.clone(),
      producers: Arc::clone(&producers),
    };
    let service = Self {
      tx,
      rx,
      producers,
      held_permits: Vec::new(),
      hold_serving: false,
      served: Vec::new(),
    };
    (service, handle)
  }

  /// Number of live producer handles + parked reserves held by the caller team.
  pub(super) fn producers(&self) -> usize {
    self.producers.load(Ordering::Acquire)
  }

  /// Request ids answered by this service, in order.
  pub(super) fn served(&self) -> &[u64] {
    &self.served
  }

  /// Number of senders currently waiting on `lane`.
  pub(super) fn senders_waiting(&self, lane: Priority) -> usize {
    self.rx.snapshot().senders_waiting(lane)
  }

  /// Reserves and holds one unit of capacity in `lane` without sending, filling the lane for
  /// backpressure and starvation tests.
  pub(super) fn hold_capacity(&mut self, lane: Priority) {
    let mut reserve = self.tx.reserve_owned(lane);
    let mut cx = Context::from_waker(Waker::noop());
    match Pin::new(&mut reserve).poll(&mut cx) {
      Poll::Ready(Ok(permit)) => self.held_permits.push(permit),
      Poll::Ready(Err(_)) => panic!("sim service channel closed while holding capacity"),
      Poll::Pending => panic!("sim service lane {lane:?} had no free capacity to hold"),
    }
  }

  /// Releases one held unit of capacity, passing it to the next waiting reserve if any.
  pub(super) fn release_capacity(&mut self) {
    let permit = self
      .held_permits
      .pop()
      .expect("a held capacity permit exists to release");
    drop(permit);
  }

  /// Pauses or resumes serving queued requests.
  pub(super) fn set_hold_serving(&mut self, hold: bool) {
    self.hold_serving = hold;
  }

  /// Whether the service can serve a queued request on its next step.
  pub(super) fn can_serve(&self) -> bool {
    if self.hold_serving {
      return false;
    }
    let snap = self.rx.snapshot();
    snap.queued(Priority::Interactive) > 0 || snap.queued(Priority::Batch) > 0
  }

  /// Serves one queued request if available, answering with its request id.
  pub(super) fn serve_one(&mut self) -> bool {
    if self.hold_serving {
      return false;
    }
    let mut batch = Vec::with_capacity(1);
    match self.rx.try_recv_many(&mut batch, Quota::up_to(1)) {
      Ok(0) | Err(_) => false,
      Ok(_) => {
        for received in batch {
          let (req, reply) = received.into_item();
          self.served.push(req);
          let _ = reply.send(Outcome::Answered(Ok(req)));
        }
        true
      }
    }
  }
}

/// Handle stored inside the simulator team's [`ServiceCell`](crate::requests::ServiceCell).
pub(super) struct SimServiceHandle {
  tx: Sender<SimReq, Priority, SimServicePolicy>,
  producers: Arc<AtomicUsize>,
}

impl Drop for SimServiceHandle {
  fn drop(&mut self) {
    self.producers.fetch_sub(1, Ordering::AcqRel);
  }
}

impl ServiceHandle<SimSvc> for SimServiceHandle {
  fn refusal(&self) -> Option<Refused> {
    None
  }

  fn start_reserve(&self, lane: Priority) -> Result<StartedReserve<SimSvc>, Box<Refused>> {
    self.producers.fetch_add(1, Ordering::AcqRel);
    let reserve = self.tx.reserve_owned(lane);
    Ok(StartedReserve::from_impl(SimServiceReserve {
      reserve: Some(reserve),
      producers: Some(Arc::clone(&self.producers)),
    }))
  }
}

/// Parked reserve on [`SimService`].
struct SimServiceReserve {
  reserve: Option<ReserveOwned<SimReq, Priority, SimServicePolicy>>,
  producers: Option<Arc<AtomicUsize>>,
}

impl ReleaseReserve for SimServiceReserve {
  fn release(mut self, caught: &mut Vec<Caught>) {
    if let Some(reserve) = self.reserve.take() {
      let_go(reserve, CallbackKind::Waker, caught);
    }
    if let Some(producers) = self.producers.take() {
      producers.fetch_sub(1, Ordering::AcqRel);
    }
  }
}

impl Drop for SimServiceReserve {
  fn drop(&mut self) {
    if let Some(reserve) = self.reserve.take() {
      discard(reserve);
    }
    if let Some(producers) = self.producers.take() {
      producers.fetch_sub(1, Ordering::AcqRel);
    }
  }
}

impl ReserveImpl<SimSvc> for SimServiceReserve {
  fn poll_and_send(
    &mut self,
    cx: &mut Context<'_>,
    request: &mut Option<u64>,
    caught: &mut Vec<Caught>,
  ) -> ReservePoll<SimSvc> {
    let Some(reserve) = self.reserve.as_mut() else {
      return ReservePoll::Refused(Box::new(Refused::Stopped(Stopping::Aborting)));
    };
    match Pin::new(reserve).poll(cx) {
      Poll::Pending => ReservePoll::Pending,
      Poll::Ready(Ok(permit)) => {
        let _ = self.reserve.take();
        let producers = self.producers.take();
        let Some(item) = request.take() else {
          discard(permit);
          if let Some(producers) = producers {
            producers.fetch_sub(1, Ordering::AcqRel);
          }
          return ReservePoll::Refused(Box::new(Refused::Stopped(Stopping::Aborting)));
        };
        let (tx, rx) = oneshot::channel();
        let sent = permit.send((item, tx));
        if let Some(producers) = producers {
          producers.fetch_sub(1, Ordering::AcqRel);
        }
        match sent {
          Ok(()) => ReservePoll::Sent(StartedReply::from_impl(SimReply { rx })),
          Err(SendError((returned_item, returned_tx))) => {
            *request = Some(returned_item);
            discard(returned_tx);
            discard(rx);
            ReservePoll::Refused(Box::new(Refused::Stopped(Stopping::Aborting)))
          }
        }
      }
      Poll::Ready(Err(fairlane::Closed)) => {
        if let Some(reserve) = self.reserve.take() {
          let_go(reserve, CallbackKind::Waker, caught);
        }
        if let Some(producers) = self.producers.take() {
          producers.fetch_sub(1, Ordering::AcqRel);
        }
        ReservePoll::Refused(Box::new(Refused::Stopped(Stopping::Aborting)))
      }
    }
  }
}

/// Parked reply receiver on [`SimService`].
struct SimReply {
  rx: oneshot::Receiver<Outcome<Result<u64, &'static str>, &'static str>>,
}

impl ReplyImpl<SimSvc> for SimReply {
  fn poll_reply(&mut self, cx: &mut Context<'_>) -> Poll<RequestOutcome<SimSvc>> {
    match Pin::new(&mut self.rx).poll(cx) {
      Poll::Pending => Poll::Pending,
      Poll::Ready(Ok(Outcome::Answered(Ok(response)))) => Poll::Ready(Ok(response)),
      Poll::Ready(Ok(Outcome::Answered(Err(error)))) => {
        Poll::Ready(Err(RequestError::Failed(error)))
      }
      Poll::Ready(Ok(Outcome::Unanswered(unanswered))) => {
        Poll::Ready(Err(RequestError::Unanswered(unanswered)))
      }
      Poll::Ready(Err(oneshot::Canceled)) => {
        Poll::Ready(Err(RequestError::Unanswered(Unanswered::Dropped)))
      }
    }
  }

  fn withdraw(&mut self, _: &mut Vec<Caught>) {
    self.rx.close();
  }
}
