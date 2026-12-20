//! Asking another team: the description of a service, and why a request got no answer.

use core::{any::Any, fmt, mem, task::Waker};
use std::sync::PoisonError;

use fairlane::{Lane, Policy, ReserveOwned};

use crate::{
  CallbackKind, TeamLane, Unanswered,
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
