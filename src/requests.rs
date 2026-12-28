//! Asking another team: the description of a service, and why a request got no answer.

use core::{
  any::{Any, TypeId},
  fmt,
  future::Future,
  mem,
  panic::AssertUnwindSafe,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::BTreeMap,
  panic::{catch_unwind, resume_unwind},
  sync::PoisonError,
};

use fairlane::{Lane, Policy, ReserveOwned};
use futures_channel::oneshot;

use crate::{
  CallbackKind, Claim, Outcome, Refused, Stopping, TeamLane, Unanswered,
  cell::{Taken, wake_parked},
  claim::{discard, let_go},
  held::Held,
  member::Caught,
  park::park_on,
  pooled::{Producer, TeamReserve},
  sync::{Arc, Mutex, lock},
};

/// One team that other teams' bodies may ask, described: its key.
///
/// It has the name of `tower::Service`, and is another thing. That trait is the callable itself;
/// this one is a service's description, the vocabularies of the team that answers, and nothing is
/// called through it. A unit type implements it, once, beside the team that answers. A module that
/// uses both writes a path.
pub trait Service: Copy + Send + Sync + 'static {
  /// What the service is asked.
  type Request;
  /// What it answers.
  type Response;
  /// Its body's own error, for one request.
  type Error;
  /// Its body's failure that is not one request's.
  type Fault;
  /// The lanes it is asked on.
  type Lane: TeamLane;
}

/// The body `Self` may ask the team `K`: a marker, written beside the body, once for each team it
/// asks. A body that asks a team it did not declare does not compile.
pub trait Calls<K: Service> {}

/// A request that got no answer.
#[derive(Debug, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum RequestError<E, F> {
  /// The service's body answered with its own error.
  Failed(E),
  /// The service's body did not answer: the outcome says why.
  Unanswered(Unanswered<F>),
  /// The team was handed no way to that service.
  Undeclared,
}

impl<E: fmt::Display, F> fmt::Display for RequestError<E, F> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Failed(error) => write!(f, "the service failed the request: {error}"),
      Self::Unanswered(_) => f.write_str("the service did not answer the request"),
      Self::Undeclared => f.write_str("the team was handed no way to that service"),
    }
  }
}

impl<E: fmt::Debug + fmt::Display, F: fmt::Debug> std::error::Error for RequestError<E, F> {}

/// Outcome delivered across one request's reply channel.
type ReplyOutcome<Resp, E, F> = Outcome<Result<Resp, E>, F>;

/// Shared state between a [`Reply`] sender and its receiving half.
///
/// Storing the caller-owned [`ReplyOutcome`] outside `futures-channel`'s oneshot ensures that
/// waking or dropping the `()` notification channel can never drop a caller value inside a wake
/// unwind.
struct ReplyState<Resp, E, F> {
  outcome: Option<Held<ReplyOutcome<Resp, E, F>>>,
  closed: bool,
}

type ReplySlot<Resp, E, F> = Arc<Mutex<ReplyState<Resp, E, F>>>;

/// Receiving half paired with a [`Reply`].
struct ReplyHalf<Resp, E, F> {
  rx: Held<oneshot::Receiver<()>>,
  slot: Option<ReplySlot<Resp, E, F>>,
}

impl<Resp, E, F> ReplyHalf<Resp, E, F> {
  /// Marks the reply closed and takes any buffered outcome out under the lock.
  fn take_outcome(&mut self) -> Option<ReplyOutcome<Resp, E, F>> {
    let slot = self.slot.take()?;
    let held = {
      let mut state = lock(&slot);
      state.closed = true;
      state.outcome.take()
    };
    drop(slot);
    held.and_then(Held::into_inner)
  }

  /// Polls the `()` notification receiver once, taking the outcome out of the shared slot once
  /// settled or cancelled.
  fn poll_slot(
    &mut self,
    cx: &mut Context<'_>,
  ) -> Poll<Result<ReplyOutcome<Resp, E, F>, oneshot::Canceled>> {
    let Some(rx) = self.rx.get_mut() else {
      let outcome = self.take_outcome();
      return Poll::Ready(outcome.ok_or(oneshot::Canceled));
    };
    match Pin::new(rx).poll(cx) {
      Poll::Pending => Poll::Pending,
      Poll::Ready(Ok(())) | Poll::Ready(Err(oneshot::Canceled)) => {
        if let Some(rx) = self.rx.take() {
          discard(rx);
        }
        let outcome = self.take_outcome();
        Poll::Ready(outcome.ok_or(oneshot::Canceled))
      }
    }
  }

  /// Withdraws the request: the slot reads closed, so that a later outcome is dropped where it is
  /// made; then the notification receiver goes under a catch, which `Reply::is_withdrawn` reads. An
  /// outcome that came before stays in the slot, for this half's drop.
  fn withdraw(&mut self, caught: &mut Vec<Caught>) {
    if let Some(slot) = self.slot.as_ref() {
      lock(slot).closed = true;
    }
    if let Some(rx) = self.rx.take() {
      let_go(rx, CallbackKind::Waker, caught);
    }
  }

  /// Non-blocking receive for unit tests.
  #[cfg(test)]
  fn try_recv(&mut self) -> Result<Option<ReplyOutcome<Resp, E, F>>, oneshot::Canceled> {
    let Some(rx) = self.rx.get_mut() else {
      return Err(oneshot::Canceled);
    };
    match rx.try_recv() {
      Ok(Some(())) => {
        if let Some(rx) = self.rx.take() {
          discard(rx);
        }
        Ok(self.take_outcome())
      }
      Ok(None) => Ok(None),
      Err(oneshot::Canceled) => {
        if let Some(rx) = self.rx.take() {
          discard(rx);
        }
        match self.take_outcome() {
          Some(outcome) => Ok(Some(outcome)),
          None => Err(oneshot::Canceled),
        }
      }
    }
  }
}

impl<Resp, E, F> Drop for ReplyHalf<Resp, E, F> {
  /// Never unwinds: drops the notification receiver under a catch first so `Reply::is_withdrawn`
  /// observes cancellation without unwinding through a retained waker's destructor, then releases
  /// any buffered outcome outside the lock under a catch.
  fn drop(&mut self) {
    if let Some(rx) = self.rx.take() {
      discard(rx);
    }
    if let Some(slot) = self.slot.take() {
      let undelivered = {
        let mut state = lock(&slot);
        state.closed = true;
        state.outcome.take()
      };
      drop(slot);
      drop(undelivered);
    }
  }
}

/// Awaits a [`ReplyHalf`], catching waker panics so the receiver and any previously registered
/// waker or buffered outcome are released outside the unwind before propagating the panic.
struct HeldOneshot<Resp, E, F> {
  half: Option<ReplyHalf<Resp, E, F>>,
}

impl<Resp, E, F> Future for HeldOneshot<Resp, E, F> {
  type Output = Result<ReplyOutcome<Resp, E, F>, oneshot::Canceled>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let Some(half) = self.half.as_mut() else {
      return Poll::Ready(Err(oneshot::Canceled));
    };
    // The closure polls the notification receiver alone; on waker panic `self.half` stays intact
    // so we drop the receiver and its slot outside the unwind before resuming the panic.
    let polled = catch_unwind(AssertUnwindSafe(|| half.poll_slot(cx)));
    match polled {
      Ok(Poll::Pending) => Poll::Pending,
      Ok(Poll::Ready(outcome)) => {
        drop(self.half.take());
        Poll::Ready(outcome)
      }
      Err(payload) => {
        drop(self.half.take());
        resume_unwind(payload)
      }
    }
  }
}

/// Owned permit for sending one request to a service team.
type RequestsPermit<Req, Resp, E, F, L> = crate::OwnedPermit<Req, Reply<Resp, E, F>, L>;

/// Outcome of polling [`HeldReserve`] inside [`Requests::call`].
enum ReserveOutcome<Req, Resp, E, F, L: TeamLane>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  Permit(RequestsPermit<Req, Resp, E, F, L>),
  Refused(Box<Refused>),
  Panicked(Box<dyn Any + Send>),
}

/// Awaits an owned service reserve directly so futures over borrowed error or fault types stay
/// `Send`, returning caught waker panics so [`Requests::call`] can drop the unsent request
/// outside the unwind before resuming.
struct HeldReserve<Req, Resp, E, F, L: TeamLane>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  reserve: Option<TeamReserve<Req, Reply<Resp, E, F>, L>>,
}

impl<Req, Resp, E, F, L: TeamLane> Future for HeldReserve<Req, Resp, E, F, L>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  type Output = ReserveOutcome<Req, Resp, E, F, L>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let Some(reserve) = self.reserve.as_mut() else {
      return Poll::Ready(ReserveOutcome::Refused(Box::new(Refused::Stopped(
        Stopping::Aborting,
      ))));
    };
    let mut caught = Vec::new();
    // The closure polls the channel reserve alone; on unwind `self.reserve` stays intact so we
    // release it outside the unwind and hand the panic back for the caller future to release the
    // unsent request before resuming.
    let polled = catch_unwind(AssertUnwindSafe(|| reserve.poll(cx, &mut caught)));
    drop(caught);
    match polled {
      Ok(Poll::Pending) => Poll::Pending,
      Ok(Poll::Ready(Ok(owned))) => {
        let _ = self.reserve.take();
        Poll::Ready(ReserveOutcome::Permit(crate::OwnedPermit::new(owned)))
      }
      Ok(Poll::Ready(Err(refused))) => {
        let _ = self.reserve.take();
        Poll::Ready(ReserveOutcome::Refused(refused))
      }
      Err(payload) => {
        drop(self.reserve.take());
        Poll::Ready(ReserveOutcome::Panicked(payload))
      }
    }
  }
}

/// One request's [`Claim`]: a service team uses it as its claim type, and settles each request
/// with `Result<Resp, E>`.
///
/// Its origin is `()`. The claim reads withdrawn once the caller stops waiting for the reply;
/// settling it delivers the outcome to the caller, or drops the outcome if the caller already let
/// go.
pub struct Reply<Resp, E, F> {
  tx: Held<oneshot::Sender<()>>,
  slot: Option<ReplySlot<Resp, E, F>>,
}

impl<Resp, E, F> Reply<Resp, E, F> {
  /// Makes a paired claim and reply receiver for one request.
  fn pair() -> (Self, ReplyHalf<Resp, E, F>) {
    let slot = Arc::new(Mutex::new(ReplyState {
      outcome: None,
      closed: false,
    }));
    let (tx, rx) = oneshot::channel();
    (
      Self {
        tx: Held::new(tx),
        slot: Some(Arc::clone(&slot)),
      },
      ReplyHalf {
        rx: Held::new(rx),
        slot: Some(slot),
      },
    )
  }
}

impl<Resp, E, F> fmt::Debug for Reply<Resp, E, F> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Reply").finish_non_exhaustive()
  }
}

impl<Resp, E, F> Claim for Reply<Resp, E, F>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  type Answer = Result<Resp, E>;
  type Fault = F;
  type Origin = ();

  fn origin(&self) -> Self::Origin {}

  fn is_withdrawn(&self) -> bool {
    self.tx.get().is_none_or(oneshot::Sender::is_canceled)
  }

  fn settle(mut self, outcome: Outcome<Self::Answer, Self::Fault>) {
    let Some(slot) = self.slot.take() else {
      discard(outcome);
      return;
    };
    let held = Held::new(outcome);
    let rejected = {
      let mut state = lock(&slot);
      if state.closed {
        Some(held)
      } else {
        state.outcome = Some(held);
        None
      }
    };
    if let Some(rejected) = rejected {
      drop(rejected);
      if let Some(tx) = self.tx.take() {
        discard(tx);
      }
      drop(slot);
      return;
    }
    let Some(tx) = self.tx.take() else {
      let undelivered = lock(&slot).outcome.take();
      drop(undelivered);
      drop(slot);
      return;
    };
    // The oneshot carries `()` only, so even if the waker panics while cancellation drops the
    // receiver, no caller payload can drop during the wake unwind.
    let sent = catch_unwind(AssertUnwindSafe(move || tx.send(())));
    match sent {
      Ok(Ok(())) => {
        drop(slot);
      }
      Ok(Err(())) => {
        let undelivered = lock(&slot).outcome.take();
        drop(undelivered);
        drop(slot);
      }
      Err(payload) => {
        let undelivered = {
          let mut state = lock(&slot);
          if state.closed {
            state.outcome.take()
          } else {
            None
          }
        };
        drop(undelivered);
        // Release our slot reference before resuming the waker panic so no payload drops inside
        // the unwind if cancellation completed concurrently.
        drop(slot);
        resume_unwind(payload)
      }
    }
  }
}

/// Maps a oneshot reply outcome into the public `Result<Resp, RequestError<E, F>>`.
#[expect(
  clippy::result_large_err,
  reason = "the error variant carries the public RequestError type"
)]
fn outcome_to_request<Resp, E, F>(
  outcome: Result<ReplyOutcome<Resp, E, F>, oneshot::Canceled>,
) -> Result<Resp, RequestError<E, F>> {
  match outcome {
    Ok(Outcome::Answered(Ok(response))) => Ok(response),
    Ok(Outcome::Answered(Err(error))) => Err(RequestError::Failed(error)),
    Ok(Outcome::Unanswered(unanswered)) => Err(RequestError::Unanswered(unanswered)),
    Err(oneshot::Canceled) => Err(RequestError::Unanswered(Unanswered::Dropped)),
  }
}

/// Request-reply wrapper over a pooled service team's [`Producer`].
///
/// Cloning shares the underlying producer and holds the service team's input open. Keep no spare
/// clone outside the caller teams that use this service: every live clone keeps the service team
/// from seeing end of input when its callers stop.
///
/// The same waker, payload, and lane contract that binds [`Producer`] binds every call through
/// `Requests`, and so does what the crate asks of all [caller code](crate#caller-code).
pub struct Requests<Req, Resp, E, F, L: TeamLane>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  producer: Producer<Req, Reply<Resp, E, F>, L>,
}

impl<Req, Resp, E, F, L: TeamLane> Requests<Req, Resp, E, F, L>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  /// Wraps a service team's [`Producer`] whose claim type is [`Reply`].
  ///
  /// A launch whose producer goes in here needs no type written: this names the team's claim.
  pub fn over(producer: Producer<Req, Reply<Resp, E, F>, L>) -> Self {
    Self { producer }
  }

  /// Sends `request` to the service on `lane` and awaits its answer.
  ///
  /// Dropping the future before it resolves withdraws the request: if it has already entered the
  /// service, the service sees the item as withdrawn and any late reply is discarded.
  ///
  /// # Errors
  ///
  /// [`RequestError::Failed`] if the service answered with its own error, or
  /// [`RequestError::Unanswered`] if the request was refused or left unanswered. Never returns
  /// [`RequestError::Undeclared`].
  #[expect(
    clippy::result_large_err,
    reason = "the error variant carries the public RequestError type"
  )]
  pub fn call(
    &self,
    lane: L,
    request: Req,
  ) -> impl Future<Output = Result<Resp, RequestError<E, F>>> + Send + use<Req, Resp, E, F, L>
  where
    Req: Send,
  {
    let started = self.producer.start_reserve_owned(lane);
    let request = Held::new(request);
    async move {
      let reserve = match started {
        Ok(reserve) => HeldReserve {
          reserve: Some(reserve),
        },
        Err(refused) => {
          return Err(RequestError::Unanswered(refused_to_unanswered(*refused)));
        }
      };
      let permit = match reserve.await {
        ReserveOutcome::Permit(permit) => permit,
        ReserveOutcome::Refused(refused) => {
          drop(request);
          return Err(RequestError::Unanswered(refused_to_unanswered(*refused)));
        }
        ReserveOutcome::Panicked(payload) => {
          // Drop the unsent request outside the unwind before resuming the caller waker's panic.
          drop(request);
          resume_unwind(payload)
        }
      };
      let (reply, half) = Reply::pair();
      let rx = HeldOneshot { half: Some(half) };
      let Some(request) = request.into_inner() else {
        return Err(RequestError::Unanswered(Unanswered::Withdrawn));
      };
      if let Err(returned) = permit.send(request, reply) {
        let (item, claim, refused) = returned.into_parts();
        discard(item);
        discard(claim);
        return Err(RequestError::Unanswered(refused_to_unanswered(refused)));
      }
      outcome_to_request(rx.await)
    }
  }

  /// Sends `request` to the service on `lane` and blocks the calling thread until it answers.
  ///
  /// For callers outside a runtime only. A resident member must ask another team through its turn's
  /// request door ([`Turn::request`](crate::Turn::request) or
  /// [`AsyncTurn::request`](crate::AsyncTurn::request)), never through `call_blocking`: debug
  /// builds assert that the calling thread is not a resident member thread.
  ///
  /// # Errors
  ///
  /// As [`call`](Self::call)'s.
  #[expect(
    clippy::result_large_err,
    reason = "the error variant carries the public RequestError type"
  )]
  pub fn call_blocking(&self, lane: L, request: Req) -> Result<Resp, RequestError<E, F>>
  where
    Req: Send,
  {
    #[cfg(all(debug_assertions, not(loom)))]
    if crate::member::on_member_thread() {
      // Discard the unsent request under a catch before raising the diagnostic so a panicking
      // request destructor cannot abort during the assertion unwind.
      discard(request);
      panic!(
        "a member must ask another team through `Turn::request`, not `Requests::call_blocking`"
      );
    }
    park_on(self.call(lane, request))
  }
}

impl<Req, Resp, E, F, L: TeamLane> Clone for Requests<Req, Resp, E, F, L>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  fn clone(&self) -> Self {
    Self {
      producer: self.producer.clone(),
    }
  }
}

impl<Req, Resp, E, F, L: TeamLane> fmt::Debug for Requests<Req, Resp, E, F, L>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Requests").finish_non_exhaustive()
  }
}

/// The handle of the service `S`: [`Requests`], with the types that `S` names as a [`Service`].
///
/// It is that very type under a shorter name, so either is taken where the other is. An alias
/// carries no bound: code that is generic over `S` writes those of [`Requests`] itself.
///
/// # Examples
///
/// ```
/// use core::any::TypeId;
///
/// use resident::{Priority, Requests, Service, ServiceRequests};
///
/// /// The team that measures a text.
/// #[derive(Clone, Copy)]
/// struct Length;
///
/// impl Service for Length {
///   type Request = String;
///   type Response = usize;
///   type Error = &'static str;
///   type Fault = String;
///   type Lane = Priority;
/// }
///
/// /// Whoever asks that team keeps its handle.
/// struct Caller {
///   lengths: ServiceRequests<Length>,
/// }
///
/// type Spelled = Requests<String, usize, &'static str, String, Priority>;
/// assert_eq!(TypeId::of::<ServiceRequests<Length>>(), TypeId::of::<Spelled>());
/// ```
pub type ServiceRequests<S> = Requests<
  <S as Service>::Request,
  <S as Service>::Response,
  <S as Service>::Error,
  <S as Service>::Fault,
  <S as Service>::Lane,
>;

/// The claim type of the team that answers for the service `S`: [`Reply`], with the types that `S`
/// names as a [`Service`].
///
/// That team's launch names it: `pooled::threads::<_, _, ServiceReply<S>, _, _, _>(..)`.
pub type ServiceReply<S> =
  Reply<<S as Service>::Response, <S as Service>::Error, <S as Service>::Fault>;

/// Parked reply receiver for a request sent through [`Requests`].
///
/// Unwraps any buffered outcome on normal drop so [`ErasedReply::drop_catching`] catches a
/// response's destructor panic and reports it as [`CallbackKind::Drop`], while never unwinding a
/// second time if already panicking.
struct OneshotReply<Resp, E, F> {
  half: ReplyHalf<Resp, E, F>,
}

impl<Resp, E, F> Drop for OneshotReply<Resp, E, F> {
  fn drop(&mut self) {
    if let Some(rx) = self.half.rx.take() {
      discard(rx);
    }
    if let Some(slot) = self.half.slot.take() {
      let undelivered = {
        let mut state = lock(&slot);
        state.closed = true;
        state.outcome.take()
      };
      drop(slot);
      if let Some(held) = undelivered {
        if std::thread::panicking() {
          drop(held);
        } else {
          drop(held.into_inner());
        }
      }
    }
  }
}

impl<K: Service> ReplyImpl<K> for OneshotReply<K::Response, K::Error, K::Fault>
where
  K::Response: Send + 'static,
  K::Error: Send + 'static,
  K::Fault: Send + Sync + 'static,
{
  fn poll_reply(&mut self, cx: &mut Context<'_>) -> Poll<RequestOutcome<K>> {
    self.half.poll_slot(cx).map(outcome_to_request)
  }

  fn withdraw(&mut self, caught: &mut Vec<Caught>) {
    self.half.withdraw(caught);
  }
}

/// Parked reserve on a service's [`Producer`] for one request.
struct RequestsReserve<Req, Resp, E, F, L: TeamLane>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  reserve: TeamReserve<Req, Reply<Resp, E, F>, L>,
}

impl<Req, Resp, E, F, L: TeamLane> ReleaseReserve for RequestsReserve<Req, Resp, E, F, L>
where
  Resp: Send + 'static,
  E: Send + 'static,
  F: Send + Sync + 'static,
{
  fn release(self, caught: &mut Vec<Caught>) {
    self.reserve.release(caught);
  }
}

impl<K: Service> ReserveImpl<K>
  for RequestsReserve<K::Request, K::Response, K::Error, K::Fault, K::Lane>
where
  K::Request: Send + 'static,
  K::Response: Send + 'static,
  K::Error: Send + 'static,
  K::Fault: Send + Sync + 'static,
{
  fn poll_and_send(
    &mut self,
    cx: &mut Context<'_>,
    request: &mut Option<K::Request>,
    caught: &mut Vec<Caught>,
  ) -> ReservePoll<K> {
    let owned = match self.reserve.poll(cx, caught) {
      Poll::Pending => return ReservePoll::Pending,
      Poll::Ready(Ok(owned)) => owned,
      Poll::Ready(Err(refused)) => return ReservePoll::Refused(refused),
    };
    let Some(item) = request.take() else {
      discard(owned);
      return ReservePoll::Refused(Box::new(Refused::Stopped(Stopping::Aborting)));
    };
    let (reply, half) = Reply::pair();
    match owned.send(item, reply) {
      Ok(()) => ReservePoll::Sent(StartedReply::from_impl(OneshotReply { half })),
      Err(returned) => {
        // Put the unsent request back so the request machine writes `Working` before dropping it
        // under a `CallbackKind::Drop` catch.
        let (item, claim, refused) = returned.into_parts();
        *request = Some(item);
        discard(half);
        discard(claim);
        ReservePoll::Refused(Box::new(refused))
      }
    }
  }
}

impl<K: Service> ServiceHandle<K> for Requests<K::Request, K::Response, K::Error, K::Fault, K::Lane>
where
  K::Request: Send + 'static,
  K::Response: Send + 'static,
  K::Error: Send + 'static,
  K::Fault: Send + Sync + 'static,
{
  fn refusal(&self) -> Option<Refused> {
    self.producer.refusal()
  }

  fn start_reserve(&self, lane: K::Lane) -> Result<StartedReserve<K>, Box<Refused>> {
    let reserve = self.producer.start_reserve_owned(lane)?;
    Ok(StartedReserve::from_impl(RequestsReserve { reserve }))
  }
}

/// How a parked reserve is let go outside a request cell's lock when a pass, a close, or a door
/// releases it.
///
/// Letting a reserve go may pass a granted unit on and wake the lane's next waiter; panics are
/// caught under [`CallbackKind::Waker`] and appended to `caught`.
pub(crate) trait ReleaseReserve {
  /// Lets `self` go outside any cell lock, recording any waker panic in `caught`.
  fn release(self, caught: &mut Vec<Caught>);
}

impl<T, L: Lane, Y: Policy<L>> ReleaseReserve for ReserveOwned<T, L, Y> {
  fn release(self, caught: &mut Vec<Caught>) {
    let_go(self, CallbackKind::Waker, caught);
  }
}

/// Releases a type-erased concrete reserve `R` via [`ReleaseReserve::release`].
fn release_erased<R: ReleaseReserve + Any + Send>(
  boxed: Box<dyn Any + Send>,
  caught: &mut Vec<Caught>,
) {
  match boxed.downcast::<R>() {
    Ok(reserve) => (*reserve).release(caught),
    Err(other) => let_go(other, CallbackKind::Waker, caught),
  }
}

/// Type-erased parked reserve stored inside a generation's request cell.
///
/// Releasing it via [`ReleaseReserve::release`] runs its concrete release path under a catch;
/// dropping it directly (for example from an unclosed cell's drop) discards its inner value under
/// a catch without unwinding.
pub(crate) struct ErasedReserve {
  inner: Option<Box<dyn Any + Send>>,
  release: fn(Box<dyn Any + Send>, &mut Vec<Caught>),
}

impl ErasedReserve {
  /// Boxes a concrete reserve `R` into one type-erased handle.
  pub(crate) fn new<R: ReleaseReserve + Any + Send>(reserve: R) -> Self {
    Self {
      inner: Some(Box::new(reserve)),
      release: release_erased::<R>,
    }
  }

  /// Borrows the underlying reserve as `&mut dyn Any` for the typed request door to poll.
  pub(crate) fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    self.inner.as_deref_mut().map(|inner| inner as &mut dyn Any)
  }
}

impl ReleaseReserve for ErasedReserve {
  fn release(mut self, caught: &mut Vec<Caught>) {
    if let Some(inner) = self.inner.take() {
      (self.release)(inner, caught);
    }
  }
}

impl Drop for ErasedReserve {
  /// Never unwinds: any reserve not already released is discarded under a catch.
  fn drop(&mut self) {
    if let Some(inner) = self.inner.take() {
      discard(inner);
    }
  }
}

/// Type-erased parked reply receiver stored inside a generation's request cell.
///
/// Dropping it through [`drop_catching`](Self::drop_catching) catches a buffered response's
/// destructor under [`CallbackKind::Drop`] so the observer can be told; dropping it directly
/// discards it under a catch without unwinding.
///
/// A member's own drop of it withdraws the request too. Where the driver takes one out of a
/// reclaimed member's cell, it is withdrawn there, by [`withdraw`](Self::withdraw), and only what
/// it holds of a caller's waits for the guard.
pub(crate) struct ErasedReply {
  inner: Option<Box<dyn Any + Send>>,
  withdraw: WithdrawFn,
}

/// How a type-erased reply receiver is withdrawn: see [`ReplyImpl::withdraw`].
pub(crate) type WithdrawFn = fn(&mut dyn Any, &mut Vec<Caught>);

impl ErasedReply {
  /// Boxes a concrete reply receiver `R` into one type-erased handle, which has nothing to
  /// withdraw.
  #[cfg(all(test, not(loom)))]
  pub(crate) fn new<R: Any + Send>(reply: R) -> Self {
    Self::withdrawn_by(reply, |_, _| {})
  }

  /// Boxes a concrete reply receiver `R` into one type-erased handle, which `withdraw` withdraws.
  pub(crate) fn withdrawn_by<R: Any + Send>(reply: R, withdraw: WithdrawFn) -> Self {
    Self {
      inner: Some(Box::new(reply)),
      withdraw,
    }
  }

  /// Withdraws the request: its service reads it withdrawn from now on, and an answer that comes
  /// later is dropped where it is made. One that came before rests here until this handle goes.
  pub(crate) fn withdraw(&mut self, caught: &mut Vec<Caught>) {
    if let Some(inner) = self.inner.as_deref_mut() {
      (self.withdraw)(inner, caught);
    }
  }

  /// Borrows the underlying reply receiver as `&mut dyn Any` for the typed request door to poll.
  pub(crate) fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    self.inner.as_deref_mut().map(|inner| inner as &mut dyn Any)
  }

  /// Lets the reply receiver go under a catch, recording any destructor panic as
  /// [`CallbackKind::Drop`].
  pub(crate) fn drop_catching(mut self, caught: &mut Vec<Caught>) {
    if let Some(inner) = self.inner.take() {
      let_go(inner, CallbackKind::Drop, caught);
    }
  }
}

impl Drop for ErasedReply {
  /// Never unwinds: any reply receiver not already dropped is discarded under a catch.
  fn drop(&mut self) {
    if let Some(inner) = self.inner.take() {
      discard(inner);
    }
  }
}

/// What a generation's [`RequestCell`] holds while a request door is waiting: either a reserve in
/// a service's lane, or a reply's receiving half.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ParkedRequest<Res, Rep> {
  /// A reserve waiting for capacity in a service's lane.
  Reserve(Res),
  /// A reply's receiving half waiting for the service's answer.
  Reply(Rep),
}

/// Why [`RequestCell::park`] did not park its thing, handing both the thing and its waker back.
#[derive(Debug)]
pub(crate) enum ParkError<Res, Rep> {
  /// Another parked wait already rests in the cell.
  Occupied(ParkedRequest<Res, Rep>, Waker),
  /// The cell is closed: nothing rests here again.
  Closed(ParkedRequest<Res, Rep>, Waker),
}

/// Where a generation's parked request wait rests between two polls of its door: either a reserve
/// in a service's lane, or a reply's receiving half, each beside the waker of the poll that parked
/// it.
///
/// The cell knows nothing of any concrete request or service. It enforces the cell protocol:
/// - a thing brought to a closed cell is handed back, and never comes to rest there;
/// - a closed cell stays closed;
/// - nothing is dropped, released, or woken under the cell's lock;
/// - [`pass_on`](Self::pass_on) takes a parked reserve out, lets it go outside the lock under a
///   catch, and wakes its parked waker; a parked reply stays, since it is that member's alone;
/// - [`close`](Self::close) lets a parked reserve go at once outside the lock and wakes its waker,
///   and wakes and returns a parked reply so the driver hands it to the guard;
/// - a sample's [`is_parked`](Self::is_parked) reads `true` only for a parked reserve, and not for
///   a parked reply.
pub(crate) struct RequestCell<Res = ErasedReserve, Rep = ErasedReply> {
  state: Mutex<RequestState<Res, Rep>>,
}

enum RequestState<Res, Rep> {
  /// Open, with nothing parked.
  Empty,
  /// Open, with a reserve parked beside the poll's waker.
  Reserve(Res, Waker),
  /// Open, with a reply receiver parked beside the poll's waker.
  Reply(Rep, Waker),
  /// Closed: nothing rests here again.
  Closed,
}

/// Type-erased request cell held by each member generation.
pub(crate) type GenRequestCell = RequestCell<ErasedReserve, ErasedReply>;

impl<Res, Rep> RequestCell<Res, Rep> {
  pub(crate) fn new() -> Self {
    Self {
      state: Mutex::new(RequestState::Empty),
    }
  }

  /// Parks `thing` beside `waker` in an empty cell. An occupied or closed cell changes nothing and
  /// hands both back.
  pub(crate) fn park(
    &self,
    thing: ParkedRequest<Res, Rep>,
    waker: Waker,
  ) -> Result<(), ParkError<Res, Rep>> {
    let mut state = lock(&self.state);
    match *state {
      RequestState::Empty => {
        *state = match thing {
          ParkedRequest::Reserve(reserve) => RequestState::Reserve(reserve, waker),
          ParkedRequest::Reply(reply) => RequestState::Reply(reply, waker),
        };
        Ok(())
      }
      RequestState::Reserve(..) | RequestState::Reply(..) => Err(ParkError::Occupied(thing, waker)),
      RequestState::Closed => Err(ParkError::Closed(thing, waker)),
    }
  }

  /// Takes out whatever is parked here, leaving an open cell empty.
  pub(crate) fn take(&self) -> Taken<(ParkedRequest<Res, Rep>, Waker)> {
    let mut state = lock(&self.state);
    match mem::replace(&mut *state, RequestState::Empty) {
      RequestState::Empty => Taken::Nothing,
      RequestState::Reserve(reserve, waker) => {
        Taken::Held((ParkedRequest::Reserve(reserve), waker))
      }
      RequestState::Reply(reply, waker) => Taken::Held((ParkedRequest::Reply(reply), waker)),
      RequestState::Closed => {
        *state = RequestState::Closed;
        Taken::Closed
      }
    }
  }

  /// Takes out a parked reply, beside the waker that it was parked with. A parked reserve stays,
  /// and so does a closed cell.
  pub(crate) fn take_reply(&self) -> Option<(Rep, Waker)> {
    let mut state = lock(&self.state);
    match mem::replace(&mut *state, RequestState::Empty) {
      RequestState::Reply(reply, waker) => Some((reply, waker)),
      other => {
        *state = other;
        None
      }
    }
  }

  /// Takes a parked reserve out of the cell, lets it go outside the lock under a catch, and wakes
  /// the waker it was parked with. A parked reply stays untouched. Answers whether a reserve was
  /// passed on.
  pub(crate) fn pass_on(&self, caught: &mut Vec<Caught>) -> bool
  where
    Res: ReleaseReserve,
  {
    let parked = {
      let mut state = lock(&self.state);
      match mem::replace(&mut *state, RequestState::Empty) {
        RequestState::Reserve(reserve, waker) => Some((reserve, waker)),
        other => {
          *state = other;
          None
        }
      }
    };
    let Some((reserve, waker)) = parked else {
      return false;
    };
    // A handle on the service's input, let go where its unit is owed to the next in line: it may
    // run that team's observer's destructor before the member's own wake below.
    reserve.release(caught);
    wake_parked(waker, caught);
    true
  }

  /// The member's stop is raised: where a wait is parked here with another waker than `member`, the
  /// member's own, that waker is woken, and `member` takes its place. What a body holds beside its
  /// door may poll only what was woken, and the door's own poll is what reads the stop. The wait
  /// stays, and reads parked as before.
  ///
  /// It is called behind the stop's own word: a wait that parks later reads the stop once it is
  /// parked. What the wake, or the waker's drop, panicked with goes into `caught`, as a `Waker`.
  pub(crate) fn rouse(&self, member: &Waker, caught: &mut Vec<Caught>) {
    // The member's waker is the crate's own: its clone and its drop are a count.
    let own = member.clone();
    let parked = {
      let mut state = lock(&self.state);
      match &mut *state {
        RequestState::Reserve(_, waker) | RequestState::Reply(_, waker)
          if !waker.will_wake(member) =>
        {
          Some(mem::replace(waker, own))
        }
        RequestState::Empty
        | RequestState::Reserve(..)
        | RequestState::Reply(..)
        | RequestState::Closed => None,
      }
    };
    if let Some(waker) = parked {
      wake_parked(waker, caught);
    }
  }

  /// Closes the cell. A parked reserve is let go at once outside the lock under a catch and its
  /// waker is woken; it never goes to the guard. A parked reply's waker is woken outside the lock
  /// and the reply itself is returned so the caller hands it to the guard.
  pub(crate) fn close(&self, caught: &mut Vec<Caught>) -> Option<Rep>
  where
    Res: ReleaseReserve,
  {
    let was = {
      let mut state = lock(&self.state);
      mem::replace(&mut *state, RequestState::Closed)
    };
    match was {
      RequestState::Empty | RequestState::Closed => None,
      RequestState::Reserve(reserve, waker) => {
        // As in a pass: a handle on the service's input goes before the member's own wake.
        reserve.release(caught);
        wake_parked(waker, caught);
        None
      }
      RequestState::Reply(reply, waker) => {
        wake_parked(waker, caught);
        Some(reply)
      }
    }
  }

  /// Whether a reserve is parked here: the word a sample reads. A parked reply reads `false`.
  pub(crate) fn is_parked(&self) -> bool {
    matches!(&*lock(&self.state), RequestState::Reserve(..))
  }

  /// Whether either a reserve or a reply is currently parked here.
  #[allow(dead_code, reason = "read by unit tests")]
  pub(crate) fn has_parked(&self) -> bool {
    matches!(
      &*lock(&self.state),
      RequestState::Reserve(..) | RequestState::Reply(..)
    )
  }

  #[allow(dead_code, reason = "read by unit tests")]
  pub(crate) fn is_closed(&self) -> bool {
    matches!(&*lock(&self.state), RequestState::Closed)
  }
}

impl<Res, Rep> Default for RequestCell<Res, Rep> {
  fn default() -> Self {
    Self::new()
  }
}

impl<Res, Rep> Drop for RequestCell<Res, Rep> {
  /// Never unwinds: any reserve, reply, or waker still resting here is let go under a catch, with
  /// nobody to tell. Nobody shares the cell by now, so its state is read with no lock.
  fn drop(&mut self) {
    let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
    match mem::replace(state, RequestState::Closed) {
      RequestState::Empty | RequestState::Closed => {}
      RequestState::Reserve(reserve, waker) => {
        discard(reserve);
        discard(waker);
      }
      RequestState::Reply(reply, waker) => {
        discard(reply);
        discard(waker);
      }
    }
  }
}

/// Converts a team refusal into the corresponding [`Unanswered`] outcome.
pub(crate) fn refused_to_unanswered<F>(refused: Refused) -> Unanswered<F> {
  match refused {
    Refused::Displaced(displacement) => Unanswered::Displaced(displacement),
    Refused::Quarantined(loss) => Unanswered::Quarantined(loss),
    Refused::Stranded(death) => Unanswered::Stranded(death),
    Refused::Stopped(stopping) => Unanswered::Stopped(stopping),
  }
}

/// Why a [`ServiceCell`] refused a lookup or reserve before a request was sent.
#[derive(Debug)]
pub(crate) enum ServiceRefusal {
  /// The service cell is closed, or holds no handle for the requested service key.
  Undeclared,
  /// The service itself refused the request.
  Refused(Box<Refused>),
}

impl ServiceRefusal {
  /// Converts this refusal into the public [`RequestError`] returned by a request door.
  pub(crate) fn into_error<E, F>(self) -> RequestError<E, F> {
    match self {
      Self::Undeclared => RequestError::Undeclared,
      Self::Refused(refused) => RequestError::Unanswered(refused_to_unanswered(*refused)),
    }
  }
}

/// Result of polling a parked reserve and, when capacity is granted, sending the request.
pub(crate) enum ReservePoll<K: Service> {
  /// Still waiting for capacity in the service's lane.
  Pending,
  /// Capacity was granted and the request was sent; here is the reply receiver to park.
  Sent(StartedReply<K>),
  /// The service refused the reserve or the send; any unsent request remains with the caller.
  Refused(Box<Refused>),
}

/// Concrete reserve implementation backed by a service's inlet or a test handle.
pub(crate) trait ReserveImpl<K: Service>: ReleaseReserve + Any + Send {
  /// Polls for capacity and, when granted, takes the request from `request` and sends it.
  fn poll_and_send(
    &mut self,
    cx: &mut Context<'_>,
    request: &mut Option<K::Request>,
    caught: &mut Vec<Caught>,
  ) -> ReservePoll<K>;
}

/// Typed poll-and-send entry point for a started reserve of service `K`.
pub(crate) type PollReserveFn<K> = fn(
  &mut dyn Any,
  &mut Context<'_>,
  &mut Option<<K as Service>::Request>,
  &mut Vec<Caught>,
) -> ReservePoll<K>;

/// Downcasts `any` to concrete reserve `R` and invokes [`ReserveImpl::poll_and_send`].
fn poll_and_send_erased<K: Service, R: ReserveImpl<K>>(
  any: &mut dyn Any,
  cx: &mut Context<'_>,
  request: &mut Option<K::Request>,
  caught: &mut Vec<Caught>,
) -> ReservePoll<K> {
  match any.downcast_mut::<R>() {
    Some(reserve) => reserve.poll_and_send(cx, request, caught),
    None => ReservePoll::Refused(Box::new(Refused::Stopped(Stopping::Aborting))),
  }
}

/// A started reserve paired with its typed poll-and-send entry point.
///
/// The type-erased `reserve` parks directly in [`RequestCell`] with no second allocation.
pub(crate) struct StartedReserve<K: Service> {
  /// The parked reserve handle stored in a generation's request cell.
  pub(crate) reserve: ErasedReserve,
  /// Typed poll-and-send function pointer for `reserve`.
  pub(crate) poll_and_send: PollReserveFn<K>,
}

impl<K: Service> StartedReserve<K> {
  /// Boxes a concrete reserve `R` into one [`StartedReserve`] without a second allocation.
  pub(crate) fn from_impl<R: ReserveImpl<K>>(reserve: R) -> Self {
    Self {
      reserve: ErasedReserve::new(reserve),
      poll_and_send: poll_and_send_erased::<K, R>,
    }
  }
}

/// Outcome of a request to service `K`: its response, or why it got no answer.
pub(crate) type RequestOutcome<K> =
  Result<<K as Service>::Response, RequestError<<K as Service>::Error, <K as Service>::Fault>>;

/// Concrete reply receiver implementation backed by a oneshot receiver or a test fixture.
pub(crate) trait ReplyImpl<K: Service>: Any + Send {
  /// Polls for the service's answer.
  fn poll_reply(&mut self, cx: &mut Context<'_>) -> Poll<RequestOutcome<K>>;

  /// Withdraws the request, and drops nothing of a caller's but the waker of its last poll, whose
  /// panic goes into `caught`. A fixture that no service reads has nothing to do.
  fn withdraw(&mut self, caught: &mut Vec<Caught>) {
    let _ = caught;
  }
}

/// Downcasts `any` to concrete reply receiver `R` and invokes [`ReplyImpl::withdraw`].
fn withdraw_erased<K: Service, R: ReplyImpl<K>>(any: &mut dyn Any, caught: &mut Vec<Caught>) {
  if let Some(reply) = any.downcast_mut::<R>() {
    reply.withdraw(caught);
  }
}

/// Typed poll entry point for a parked reply receiver of service `K`.
pub(crate) type PollReplyFn<K> = fn(&mut dyn Any, &mut Context<'_>) -> Poll<RequestOutcome<K>>;

/// Downcasts `any` to concrete reply receiver `R` and invokes [`ReplyImpl::poll_reply`].
fn poll_reply_erased<K: Service, R: ReplyImpl<K>>(
  any: &mut dyn Any,
  cx: &mut Context<'_>,
) -> Poll<RequestOutcome<K>> {
  match any.downcast_mut::<R>() {
    Some(reply) => reply.poll_reply(cx),
    None => Poll::Ready(Err(RequestError::Unanswered(Unanswered::Dropped))),
  }
}

/// A parked reply receiver paired with its typed poll entry point.
pub(crate) struct StartedReply<K: Service> {
  /// The parked reply handle stored in a generation's request cell.
  pub(crate) reply: ErasedReply,
  /// Typed poll function pointer for `reply`.
  pub(crate) poll: PollReplyFn<K>,
}

impl<K: Service> StartedReply<K> {
  /// Boxes a concrete reply receiver `R` into one [`StartedReply`] without a second allocation.
  pub(crate) fn from_impl<R: ReplyImpl<K>>(reply: R) -> Self {
    Self {
      reply: ErasedReply::withdrawn_by(reply, withdraw_erased::<K, R>),
      poll: poll_reply_erased::<K, R>,
    }
  }
}

/// Crate-private service handle stored inside a [`ServiceCell`] for one service key `K`.
///
/// Every call runs under the service cell's lock and performs only brief crate-internal work.
pub(crate) trait ServiceHandle<K: Service>: Send + Sync + 'static {
  /// Returns the service's current refusal if it is refusing input, or `None` if open.
  fn refusal(&self) -> Option<Refused>;

  /// Starts an owned reserve in `lane` synchronously under the service cell's lock.
  fn start_reserve(&self, lane: K::Lane) -> Result<StartedReserve<K>, Box<Refused>>;
}

/// Concrete per-service wrapper stored behind `dyn Any` inside a [`ServiceCell`].
struct ServiceEntry<K: Service>(Box<dyn ServiceHandle<K>>);

/// Type-erased handle stored in [`ServiceCellBuilder`] or returned when a duplicate service
/// declaration replaces an earlier one.
///
/// Every stored value is a crate-owned [`ServiceEntry`] whose interior state stays whole across
/// any unwind, so wrapping the erased `Arc` in [`AssertUnwindSafe`] preserves `Parts`'s
/// conditional `UnwindSafe` and `RefUnwindSafe` auto traits. Its drop never unwinds: the inner
/// handle is let go under a catch, and what that panicked with is disposed of.
pub(crate) struct ErasedServiceHandle(
  Option<AssertUnwindSafe<std::sync::Arc<dyn Any + Send + Sync>>>,
);

impl ErasedServiceHandle {
  /// Wraps an erased crate-owned service entry handle.
  const fn new(handle: std::sync::Arc<dyn Any + Send + Sync>) -> Self {
    Self(Some(AssertUnwindSafe(handle)))
  }

  /// Takes the erased `Arc` out for storage inside a [`ServiceCell`].
  fn into_inner(mut self) -> Option<std::sync::Arc<dyn Any + Send + Sync>> {
    self.0.take().map(|AssertUnwindSafe(handle)| handle)
  }
}

impl Drop for ErasedServiceHandle {
  /// Never unwinds: drops the handle under a catch.
  fn drop(&mut self) {
    if let Some(AssertUnwindSafe(handle)) = self.0.take() {
      discard(handle);
    }
  }
}

/// Sorted boxed table of declared service handles keyed by each service's [`TypeId`].
type ServiceTable = Box<[(TypeId, std::sync::Arc<dyn Any + Send + Sync>)]>;

/// Collects declared service handles before launch into one sorted table for a [`ServiceCell`].
#[derive(Default)]
pub(crate) struct ServiceCellBuilder {
  entries: BTreeMap<TypeId, ErasedServiceHandle>,
}

impl ServiceCellBuilder {
  pub(crate) const fn new() -> Self {
    Self {
      entries: BTreeMap::new(),
    }
  }

  /// Registers `handle` for service `K`. If `K` was declared before, the new handle stands and
  /// the earlier handle is returned, for its caller to let go.
  pub(crate) fn insert<K: Service>(
    &mut self,
    handle: impl ServiceHandle<K>,
  ) -> Option<ErasedServiceHandle> {
    let entry: std::sync::Arc<dyn Any + Send + Sync> =
      std::sync::Arc::new(ServiceEntry::<K>(Box::new(handle)));
    self
      .entries
      .insert(TypeId::of::<K>(), ErasedServiceHandle::new(entry))
  }

  /// Builds an open [`ServiceCell`] holding one boxed table sorted by [`TypeId`].
  pub(crate) fn build(mut self) -> ServiceCell {
    let table: ServiceTable = mem::take(&mut self.entries)
      .into_iter()
      .filter_map(|(id, handle)| handle.into_inner().map(|inner| (id, inner)))
      .collect::<Vec<_>>()
      .into_boxed_slice();
    ServiceCell {
      state: Mutex::new(Some(table)),
    }
  }
}

impl Drop for ServiceCellBuilder {
  /// Never unwinds: any handles not yet moved into a [`ServiceCell`] are discarded under a catch.
  fn drop(&mut self) {
    drop(mem::take(&mut self.entries));
  }
}

/// The team's cell of declared service handles: open with one boxed table keyed by each service's
/// [`TypeId`], or closed.
///
/// A handle never leaves this cell: [`reserve`](Self::reserve) starts an owned reserve from the
/// handle while holding the cell's lock, and [`close`](Self::close) takes the table out under the
/// lock and drops every handle outside the lock under a catch before anything else of the team's.
pub(crate) struct ServiceCell {
  state: Mutex<Option<ServiceTable>>,
}

impl ServiceCell {
  #[allow(dead_code, reason = "used by Default and unit tests")]
  pub(crate) fn empty() -> Self {
    Self {
      state: Mutex::new(Some(Box::new([]))),
    }
  }

  /// Checks whether service `K` is declared in an open cell and not currently refusing input,
  /// without starting a reserve or letting any handle leave the lock.
  pub(crate) fn probe<K: Service>(&self) -> Result<(), ServiceRefusal> {
    let state = lock(&self.state);
    let Some(entries) = state.as_ref() else {
      return Err(ServiceRefusal::Undeclared);
    };
    let Ok(at) = entries.binary_search_by_key(&TypeId::of::<K>(), |(id, _)| *id) else {
      return Err(ServiceRefusal::Undeclared);
    };
    let Some(slot) = entries[at].1.downcast_ref::<ServiceEntry<K>>() else {
      return Err(ServiceRefusal::Undeclared);
    };
    match slot.0.refusal() {
      None => Ok(()),
      Some(refused) => Err(ServiceRefusal::Refused(Box::new(refused))),
    }
  }

  /// Starts an owned reserve in `lane` for service `K` while holding the cell's lock.
  ///
  /// The handle never leaves the cell. A closed cell or an undeclared service key answers
  /// [`ServiceRefusal::Undeclared`] at once.
  pub(crate) fn reserve<K: Service>(
    &self,
    lane: K::Lane,
  ) -> Result<StartedReserve<K>, ServiceRefusal> {
    let state = lock(&self.state);
    let Some(entries) = state.as_ref() else {
      return Err(ServiceRefusal::Undeclared);
    };
    let Ok(at) = entries.binary_search_by_key(&TypeId::of::<K>(), |(id, _)| *id) else {
      return Err(ServiceRefusal::Undeclared);
    };
    let entry = &entries[at].1;
    let Some(slot) = entry.downcast_ref::<ServiceEntry<K>>() else {
      return Err(ServiceRefusal::Undeclared);
    };
    slot.0.start_reserve(lane).map_err(ServiceRefusal::Refused)
  }

  /// Closes the cell and drops every handle outside the lock, each under a catch.
  ///
  /// A cell that is already closed does nothing.
  pub(crate) fn close(&self) {
    let entries = lock(&self.state).take();
    if let Some(entries) = entries {
      for (_, handle) in entries {
        discard(handle);
      }
    }
  }

  #[allow(dead_code, reason = "read by unit tests")]
  pub(crate) fn is_closed(&self) -> bool {
    lock(&self.state).is_none()
  }
}

impl Default for ServiceCell {
  fn default() -> Self {
    Self::empty()
  }
}

impl Drop for ServiceCell {
  /// Never unwinds: any handles remaining in an unclosed cell are discarded under a catch.
  fn drop(&mut self) {
    let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
    if let Some(entries) = state.take() {
      for (_, handle) in entries {
        discard(handle);
      }
    }
  }
}

/// Which step of a [`Request`] runs next. Each call of
/// [`Doors::request_step`](crate::work::Doors::request_step) makes one immediate refusal, one write
/// of the heartbeat, or one act, and moves this state to the step that follows.
pub(crate) enum RequestStep {
  /// Check immediate refusals without writing the heartbeat; otherwise either clean a stale
  /// dropped request under `Requesting` with the door bit clear, or write `Requesting` with the
  /// door bit set.
  Begin,
  /// Evict a stale parked reserve or reply from an earlier dropped request under `Requesting`
  /// with the door bit clear.
  CleanStale,
  /// Write `Working` after evicting a stale dropped request, before writing `Requesting` for the
  /// successor.
  CleanStaleWrite,
  /// Check stop or closed cell, then write `Requesting` with the door bit set before starting a
  /// reserve.
  StartReserveWrite,
  /// Recheck stop/fence/closed, start an owned reserve under the service cell's lock, and park it
  /// in the request cell.
  StartReserve,
  /// Check stop, then write `Requesting` with the door bit set before polling a parked reserve.
  ReserveWrite,
  /// Recheck stop/fence, take the reserve out of the request cell, poll it under a catch, and
  /// send or re-park.
  PollReserve,
  /// Check stop, then write `Requesting` with the door bit set before polling a parked reply.
  ReplyWrite,
  /// Recheck stop/fence, take the reply receiver out of the request cell, poll it under a catch,
  /// and answer or re-park.
  PollReply,
  /// Write `Working` after a reply arrived, then hand the answer back.
  AnsweredWrite,
  /// Take any parked reserve or reply out of the request cell on a stop, letting a reserve go at
  /// once and stashing a reply to drop after the `Working` write.
  StopTake,
  /// Write `Working` before dropping any stashed reply or unsent request on a stop.
  StopWrite,
  /// Drop any stashed reply or unsent request under a catch, then answer `Withdrawn`.
  StopDrop,
  /// Write `Working` after a service refusal that came after `Requesting` was written.
  RefusedWrite(ServiceRefusal),
  /// Drop the unsent request under a catch, then answer the refusal error.
  RefusedDrop(ServiceRefusal),
}

/// Result of [`RequestDrive::poll_reserve`].
pub(crate) enum PolledReserve {
  /// Still waiting for capacity in the service's lane.
  Pending,
  /// Capacity was granted and the request was sent; here is the reply receiver to park.
  Sent(ErasedReply),
  /// The service refused the reserve or the send.
  Refused(ServiceRefusal),
}

/// Object-safe bridge between a typed [`Request<K>`] and
/// [`Doors::request_step`](crate::work::Doors::request_step).
///
/// All state transitions, heartbeat writes, stop checks, and request-cell operations live in
/// `MemberDoors::request_step`; this trait handles only the service-typed lookup, reserve start,
/// poll, and payload drop.
pub(crate) trait RequestDrive {
  /// Reads and replaces the next step of the request state machine.
  fn take_step(&mut self) -> RequestStep;
  fn set_step(&mut self, step: RequestStep);
  /// Probes `services` for this request's service key without starting a reserve.
  fn probe(&self, services: &ServiceCell) -> Result<(), ServiceRefusal>;
  /// Starts an owned reserve under `services`'s lock and stores its poll entry point on `self`.
  fn start_reserve(&mut self, services: &ServiceCell) -> Result<ErasedReserve, ServiceRefusal>;
  /// Polls `reserve` once (and sends the request if ready), storing the reply poll entry point on
  /// `self` when sent. Invoked under a catch by `MemberDoors::request_step`.
  fn poll_reserve(
    &mut self,
    cx: &mut Context<'_>,
    reserve: &mut ErasedReserve,
    caught: &mut Vec<Caught>,
  ) -> PolledReserve;
  /// Polls `reply` once, storing the service's answer on `self` when ready. Invoked under a catch
  /// by `MemberDoors::request_step`.
  fn poll_reply(&mut self, cx: &mut Context<'_>, reply: &mut ErasedReply) -> Poll<()>;
  /// Stashes a reply receiver taken out on a stop so [`drop_pending`](Self::drop_pending) drops it
  /// after the `Working` write.
  fn stash_reply(&mut self, reply: ErasedReply);
  /// Drops any stashed reply receiver, unsent request, or discarded answer under a catch,
  /// recording panics as [`CallbackKind::Drop`].
  fn drop_pending(&mut self, caught: &mut Vec<Caught>);
  /// Records `Err(RequestError::Unanswered(Unanswered::Withdrawn))` as the final answer.
  fn finish_withdrawn(&mut self);
  /// Records `Err(refusal.into_error())` as the final answer.
  fn finish_refused(&mut self, refusal: ServiceRefusal);
}

/// One request in flight, held by its door across polls until
/// [`Doors::request_step`](crate::work::Doors::request_step) answers.
///
/// Dropping it with an unsent request, stashed reply, or untaken answer discards each under a
/// catch without unwinding.
pub(crate) struct Request<K: Service> {
  lane: K::Lane,
  item: Option<K::Request>,
  step: RequestStep,
  poll_reserve: Option<PollReserveFn<K>>,
  poll_reply: Option<PollReplyFn<K>>,
  stashed_reply: Option<ErasedReply>,
  answer: Option<RequestOutcome<K>>,
}

impl<K: Service> Request<K> {
  /// A new request for `item` on `lane`, ready at [`RequestStep::Begin`].
  pub(crate) const fn new(lane: K::Lane, item: K::Request) -> Self {
    Self {
      lane,
      item: Some(item),
      step: RequestStep::Begin,
      poll_reserve: None,
      poll_reply: None,
      stashed_reply: None,
      answer: None,
    }
  }

  /// Whether the next step of this request is an act that touches a cell or service
  /// (`StartReserve`, `PollReserve`, or `PollReply`).
  #[cfg(test)]
  pub(crate) const fn is_at_act(&self) -> bool {
    matches!(
      self.step,
      RequestStep::StartReserve | RequestStep::PollReserve | RequestStep::PollReply
    )
  }

  /// Takes the final answer once [`Doors::request_step`](crate::work::Doors::request_step) has
  /// returned [`Stepped::Done`](crate::member::Stepped::Done).
  #[expect(
    clippy::result_large_err,
    reason = "the error variant carries the public RequestError type"
  )]
  pub(crate) fn take_answer(&mut self) -> RequestOutcome<K> {
    self
      .answer
      .take()
      .unwrap_or(Err(RequestError::Unanswered(Unanswered::Withdrawn)))
  }
}

impl<K: Service> Drop for Request<K> {
  /// Never unwinds: any stashed reply, unsent request, or untaken answer is discarded under a
  /// catch.
  fn drop(&mut self) {
    if let Some(reply) = self.stashed_reply.take() {
      discard(reply);
    }
    if let Some(item) = self.item.take() {
      discard(item);
    }
    if let Some(answer) = self.answer.take() {
      discard(answer);
    }
  }
}

impl<K: Service> RequestDrive for Request<K> {
  fn take_step(&mut self) -> RequestStep {
    mem::replace(&mut self.step, RequestStep::Begin)
  }

  fn set_step(&mut self, step: RequestStep) {
    self.step = step;
  }

  fn probe(&self, services: &ServiceCell) -> Result<(), ServiceRefusal> {
    services.probe::<K>()
  }

  fn start_reserve(&mut self, services: &ServiceCell) -> Result<ErasedReserve, ServiceRefusal> {
    let started = services.reserve::<K>(self.lane)?;
    self.poll_reserve = Some(started.poll_and_send);
    Ok(started.reserve)
  }

  fn poll_reserve(
    &mut self,
    cx: &mut Context<'_>,
    reserve: &mut ErasedReserve,
    caught: &mut Vec<Caught>,
  ) -> PolledReserve {
    let (Some(poll_fn), Some(any)) = (self.poll_reserve, reserve.as_any_mut()) else {
      return PolledReserve::Refused(ServiceRefusal::Refused(Box::new(Refused::Stopped(
        Stopping::Aborting,
      ))));
    };
    match poll_fn(any, cx, &mut self.item, caught) {
      ReservePoll::Pending => PolledReserve::Pending,
      ReservePoll::Sent(started) => {
        self.poll_reserve = None;
        self.poll_reply = Some(started.poll);
        PolledReserve::Sent(started.reply)
      }
      ReservePoll::Refused(refused) => {
        self.poll_reserve = None;
        PolledReserve::Refused(ServiceRefusal::Refused(refused))
      }
    }
  }

  fn poll_reply(&mut self, cx: &mut Context<'_>, reply: &mut ErasedReply) -> Poll<()> {
    let (Some(poll_fn), Some(any)) = (self.poll_reply, reply.as_any_mut()) else {
      self.answer = Some(Err(RequestError::Unanswered(Unanswered::Dropped)));
      return Poll::Ready(());
    };
    match poll_fn(any, cx) {
      Poll::Pending => Poll::Pending,
      Poll::Ready(answer) => {
        self.poll_reply = None;
        self.answer = Some(answer);
        Poll::Ready(())
      }
    }
  }

  fn stash_reply(&mut self, reply: ErasedReply) {
    if let Some(previous) = self.stashed_reply.replace(reply) {
      discard(previous);
    }
  }

  fn drop_pending(&mut self, caught: &mut Vec<Caught>) {
    if let Some(reply) = self.stashed_reply.take() {
      reply.drop_catching(caught);
    }
    if let Some(item) = self.item.take() {
      let_go(item, CallbackKind::Drop, caught);
    }
    if let Some(answer) = self.answer.take() {
      let_go(answer, CallbackKind::Drop, caught);
    }
  }

  fn finish_withdrawn(&mut self) {
    self.answer = Some(Err(RequestError::Unanswered(Unanswered::Withdrawn)));
  }

  fn finish_refused(&mut self, refusal: ServiceRefusal) {
    self.answer = Some(Err(refusal.into_error()));
  }
}

#[cfg(test)]
mod tests;
