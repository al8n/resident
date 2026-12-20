//! Asking another team: the description of a service, and why a request got no answer.

use core::{
  any::{Any, TypeId},
  fmt, mem,
  task::{Context, Poll, Waker},
};
use std::{collections::BTreeMap, sync::PoisonError};

use fairlane::{Lane, Policy, ReserveOwned};

use crate::{
  CallbackKind, Refused, Stopping, TeamLane, Unanswered,
  cell::{Taken, wake_parked},
  claim::{discard, let_go},
  member::Caught,
  sync::{Mutex, lock},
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
#[derive(Debug)]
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

/// How a parked reserve is let go outside a request cell's lock when a pass, a close, or a door
/// releases it.
///
/// Letting a reserve go may pass a granted unit on and wake the lane's next waiter; panics are
/// caught under [`CallbackKind::Waker`] and appended to `caught`.
#[allow(dead_code, reason = "driven by the driver and member request steps")]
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
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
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
#[allow(dead_code, reason = "driven by the driver and member request steps")]
pub(crate) struct ErasedReserve {
  inner: Option<Box<dyn Any + Send>>,
  release: fn(Box<dyn Any + Send>, &mut Vec<Caught>),
}

#[allow(dead_code, reason = "driven by the driver and member request steps")]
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
#[allow(dead_code, reason = "driven by the driver and member request steps")]
pub(crate) struct ErasedReply {
  inner: Option<Box<dyn Any + Send>>,
}

#[allow(dead_code, reason = "driven by the driver and member request steps")]
impl ErasedReply {
  /// Boxes a concrete reply receiver `R` into one type-erased handle.
  pub(crate) fn new<R: Any + Send>(reply: R) -> Self {
    Self {
      inner: Some(Box::new(reply)),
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
#[allow(dead_code, reason = "driven by the driver and member request steps")]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ParkedRequest<Res, Rep> {
  /// A reserve waiting for capacity in a service's lane.
  Reserve(Res),
  /// A reply's receiving half waiting for the service's answer.
  Reply(Rep),
}

/// Why [`RequestCell::park`] did not park its thing, handing both the thing and its waker back.
#[allow(dead_code, reason = "driven by the driver and member request steps")]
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
#[allow(dead_code, reason = "driven by the driver and member request steps")]
pub(crate) struct RequestCell<Res = ErasedReserve, Rep = ErasedReply> {
  state: Mutex<RequestState<Res, Rep>>,
}

/// The four states of a [`RequestCell`].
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
#[allow(dead_code, reason = "driven by the driver and member request steps")]
pub(crate) type GenRequestCell = RequestCell<ErasedReserve, ErasedReply>;

#[allow(dead_code, reason = "driven by the driver and member request steps")]
impl<Res, Rep> RequestCell<Res, Rep> {
  /// An open, empty request cell.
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
    reserve.release(caught);
    wake_parked(waker, caught);
    true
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
  pub(crate) fn has_parked(&self) -> bool {
    matches!(
      &*lock(&self.state),
      RequestState::Reserve(..) | RequestState::Reply(..)
    )
  }

  /// Whether the cell is closed.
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
#[allow(dead_code, reason = "driven by the member's request steps")]
pub(crate) fn refused_to_unanswered<F>(refused: Refused) -> Unanswered<F> {
  match refused {
    Refused::Displaced(displacement) => Unanswered::Displaced(displacement),
    Refused::Quarantined(loss) => Unanswered::Quarantined(loss),
    Refused::Stranded(death) => Unanswered::Stranded(death),
    Refused::Stopped(stopping) => Unanswered::Stopped(stopping),
  }
}

/// Why a [`ServiceCell`] refused a lookup or reserve before a request was sent.
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
#[derive(Debug)]
pub(crate) enum ServiceRefusal {
  /// The service cell is closed, or holds no handle for the requested service key.
  Undeclared,
  /// The service itself refused the request.
  Refused(Box<Refused>),
}

#[allow(dead_code, reason = "driven by the member's request steps")]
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
#[allow(dead_code, reason = "driven by the member's request steps")]
pub(crate) enum ReservePoll<K: Service> {
  /// Still waiting for capacity in the service's lane.
  Pending,
  /// Capacity was granted and the request was sent; here is the reply receiver to park.
  Sent(StartedReply<K>),
  /// The service refused the reserve or the send; any unsent request remains with the caller.
  Refused(Box<Refused>),
}

/// Concrete reserve implementation backed by a service's inlet or a test handle.
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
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
#[allow(dead_code, reason = "driven by the member's request steps")]
pub(crate) type PollReserveFn<K> = fn(
  &mut dyn Any,
  &mut Context<'_>,
  &mut Option<<K as Service>::Request>,
  &mut Vec<Caught>,
) -> ReservePoll<K>;

/// Downcasts `any` to concrete reserve `R` and invokes [`ReserveImpl::poll_and_send`].
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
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
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
pub(crate) struct StartedReserve<K: Service> {
  /// The parked reserve handle stored in a generation's request cell.
  pub(crate) reserve: ErasedReserve,
  /// Typed poll-and-send function pointer for `reserve`.
  pub(crate) poll_and_send: PollReserveFn<K>,
}

#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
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
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
pub(crate) type RequestOutcome<K> =
  Result<<K as Service>::Response, RequestError<<K as Service>::Error, <K as Service>::Fault>>;

/// Concrete reply receiver implementation backed by a oneshot receiver or a test fixture.
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
pub(crate) trait ReplyImpl<K: Service>: Any + Send {
  /// Polls for the service's answer.
  fn poll_reply(&mut self, cx: &mut Context<'_>) -> Poll<RequestOutcome<K>>;
}

/// Typed poll entry point for a parked reply receiver of service `K`.
#[allow(dead_code, reason = "driven by the member's request steps")]
pub(crate) type PollReplyFn<K> = fn(&mut dyn Any, &mut Context<'_>) -> Poll<RequestOutcome<K>>;

/// Downcasts `any` to concrete reply receiver `R` and invokes [`ReplyImpl::poll_reply`].
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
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
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
pub(crate) struct StartedReply<K: Service> {
  /// The parked reply handle stored in a generation's request cell.
  pub(crate) reply: ErasedReply,
  /// Typed poll function pointer for `reply`.
  pub(crate) poll: PollReplyFn<K>,
}

#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
impl<K: Service> StartedReply<K> {
  /// Boxes a concrete reply receiver `R` into one [`StartedReply`] without a second allocation.
  pub(crate) fn from_impl<R: ReplyImpl<K>>(reply: R) -> Self {
    Self {
      reply: ErasedReply::new(reply),
      poll: poll_reply_erased::<K, R>,
    }
  }
}

/// Crate-private service handle stored inside a [`ServiceCell`] for one service key `K`.
///
/// Every call runs under the service cell's lock and performs only brief crate-internal work.
#[allow(
  dead_code,
  reason = "driven by the service cell and member request steps"
)]
pub(crate) trait ServiceHandle<K: Service>: Send + Sync + 'static {
  /// Returns the service's current refusal if it is refusing input, or `None` if open.
  fn refusal(&self) -> Option<Refused>;

  /// Starts an owned reserve in `lane` synchronously under the service cell's lock.
  fn start_reserve(&self, lane: K::Lane) -> Result<StartedReserve<K>, Box<Refused>>;
}

/// Concrete per-service wrapper stored behind `dyn Any` inside a [`ServiceCell`].
struct ServiceEntry<K: Service>(Box<dyn ServiceHandle<K>>);

/// Type-erased handle returned when a duplicate service declaration replaces an earlier one.
///
/// Dropping it discards the inner handle under a catch without unwinding.
#[allow(dead_code, reason = "driven by team launch and service declarations")]
pub(crate) struct ErasedServiceHandle(Option<std::sync::Arc<dyn Any + Send + Sync>>);

impl Drop for ErasedServiceHandle {
  /// Never unwinds: drops the replaced handle under a catch.
  fn drop(&mut self) {
    if let Some(handle) = self.0.take() {
      discard(handle);
    }
  }
}

/// Sorted boxed table of declared service handles keyed by each service's [`TypeId`].
type ServiceTable = Box<[(TypeId, std::sync::Arc<dyn Any + Send + Sync>)]>;

/// Collects declared service handles before launch into one sorted table for a [`ServiceCell`].
#[allow(dead_code, reason = "driven by team launch and tests")]
#[derive(Default)]
pub(crate) struct ServiceCellBuilder {
  entries: BTreeMap<TypeId, std::sync::Arc<dyn Any + Send + Sync>>,
}

#[allow(dead_code, reason = "driven by team launch and tests")]
impl ServiceCellBuilder {
  /// An empty service builder.
  pub(crate) fn new() -> Self {
    Self {
      entries: BTreeMap::new(),
    }
  }

  /// Registers `handle` for service `K`. If `K` was declared before, the new handle stands and
  /// the earlier handle is returned so the caller can hand it to the guard.
  pub(crate) fn insert<K: Service>(
    &mut self,
    handle: impl ServiceHandle<K>,
  ) -> Option<ErasedServiceHandle> {
    let entry: std::sync::Arc<dyn Any + Send + Sync> =
      std::sync::Arc::new(ServiceEntry::<K>(Box::new(handle)));
    self
      .entries
      .insert(TypeId::of::<K>(), entry)
      .map(|replaced| ErasedServiceHandle(Some(replaced)))
  }

  /// Builds an open [`ServiceCell`] holding one boxed table sorted by [`TypeId`].
  pub(crate) fn build(self) -> ServiceCell {
    let table: ServiceTable = self
      .entries
      .into_iter()
      .collect::<Vec<_>>()
      .into_boxed_slice();
    ServiceCell {
      state: Mutex::new(Some(table)),
    }
  }
}

/// The team's cell of declared service handles: open with one boxed table keyed by each service's
/// [`TypeId`], or closed.
///
/// A handle never leaves this cell: [`reserve`](Self::reserve) starts an owned reserve from the
/// handle while holding the cell's lock, and [`close`](Self::close) takes the table out under the
/// lock and drops every handle outside the lock under a catch before anything else of the team's.
#[allow(dead_code, reason = "driven by the driver and member request steps")]
pub(crate) struct ServiceCell {
  state: Mutex<Option<ServiceTable>>,
}

#[allow(dead_code, reason = "driven by the driver and member request steps")]
impl ServiceCell {
  /// An open service cell with no declared services.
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

  /// Whether the cell is closed.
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

/// Which step of a [`Request`] runs next. Each call of [`Doors::request_step`](crate::work::Doors::request_step)
/// makes one immediate refusal, one write of the heartbeat, or one act, and moves this state to
/// the step that follows.
#[allow(dead_code, reason = "driven by request doors and member tests")]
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
#[allow(dead_code, reason = "driven by the member's request steps")]
pub(crate) enum PolledReserve {
  /// Still waiting for capacity in the service's lane.
  Pending,
  /// Capacity was granted and the request was sent; here is the reply receiver to park.
  Sent(ErasedReply),
  /// The service refused the reserve or the send.
  Refused(ServiceRefusal),
}

/// Object-safe bridge between a typed [`Request<K>`] and [`Doors::request_step`](crate::work::Doors::request_step).
///
/// All state transitions, heartbeat writes, stop checks, and request-cell operations live in
/// `MemberDoors::request_step`; this trait handles only the service-typed lookup, reserve start,
/// poll, and payload drop.
#[allow(dead_code, reason = "driven by the member's request steps")]
pub(crate) trait RequestDrive {
  /// Reads and replaces the next step of the request state machine.
  fn take_step(&mut self) -> RequestStep;
  /// Sets the next step of the request state machine.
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
#[allow(dead_code, reason = "driven by request doors and member tests")]
pub(crate) struct Request<K: Service> {
  lane: K::Lane,
  item: Option<K::Request>,
  step: RequestStep,
  poll_reserve: Option<PollReserveFn<K>>,
  poll_reply: Option<PollReplyFn<K>>,
  stashed_reply: Option<ErasedReply>,
  answer: Option<RequestOutcome<K>>,
}

#[allow(dead_code, reason = "driven by request doors and member tests")]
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
