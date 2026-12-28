//! The runtime a team runs its tasks and its timers on: `agnostic-lite`'s traits, and tokio's
//! runtime behind the `tokio` feature. A team has no executor of its own. Whoever writes a runtime
//! of their own implements [`LocalRuntimeLite`] beside [`RuntimeLite`].
//!
//! Every team needs its runtime's timers: by them its supervisor samples the members' heartbeats,
//! and times a rebuild, a build's limit, a stop's deadline and its grace. A timer that panics is
//! told as [`Event::CallbackPanicked`](crate::Event::CallbackPanicked), under
//! [`CallbackKind::Waker`](crate::CallbackKind::Waker), and another is made in its place. Where the
//! runtime makes none, or that one panics at its first poll too, the team could time no stall and
//! no stop: it stops at once, as at an aborting stop that gives no grace, and an aborting stop that
//! is under way ends its grace, however long that is. A launch there is refused, as where the
//! runtime drops the team's supervisor.

pub use agnostic_lite::{LocalRuntimeLite, RuntimeLite};

#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub use agnostic_lite::tokio::TokioRuntime;
