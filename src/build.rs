//! Building a member's state.

use core::fmt;

use crate::Member;

/// How a member's state is built, on its own thread.
///
/// A build, and the drop of what it made, are [caller code](crate#caller-code).
pub trait Build: Send + Sync + 'static {
  /// What is built: the member's state, which is its body.
  type State;
  /// What a build that said no carries.
  type Error;

  /// Builds one state of `member`. Called on the member's own thread, once for each state.
  ///
  /// # Errors
  ///
  /// [`Unbuilt::Later`]: not now. It counts as a loss, and is tried again under the restart
  /// policy.
  ///
  /// [`Unbuilt::Never`]: this member is not built again in this process.
  fn build(&self, member: Member) -> Result<Self::State, Unbuilt<Self::Error>>;
}

/// How a member's state is built, awaited in the member's own task.
///
/// A build, and the drop of what it made, are [caller code](crate#caller-code).
pub trait AsyncBuild: Send + Sync + 'static {
  /// What is built: the member's state, which is its body.
  type State: Send;
  /// What a build that said no carries.
  type Error;

  /// Builds one state of `member`. Awaited in the member's own task, once for each state.
  ///
  /// # Errors
  ///
  /// As [`Build::build`]'s.
  fn build(
    &self,
    member: Member,
  ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send;
}

/// A state that was not built.
#[derive(Debug, Clone, PartialEq, Eq, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Unbuilt<E> {
  /// Not now: it counts as a loss, and is tried again under the restart policy.
  Later(E),
  /// Not in this process: the member is not built again.
  Never(E),
}

impl<E: fmt::Display> fmt::Display for Unbuilt<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Later(error) => write!(f, "the state was not built, and is tried again: {error}"),
      Self::Never(error) => write!(f, "the state is not built in this process: {error}"),
    }
  }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for Unbuilt<E> {}
