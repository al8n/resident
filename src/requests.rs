//! Asking another team: the description of a service, and why a request got no answer.

use core::fmt;

use crate::{TeamLane, Unanswered};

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
