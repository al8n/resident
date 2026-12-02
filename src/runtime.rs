//! The runtime a team runs its tasks and its timers on: `agnostic-lite`'s traits, and tokio's
//! runtime behind the `tokio` feature. A team has no executor of its own.

pub use agnostic_lite::{LocalRuntimeLite, RuntimeLite};

#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub use agnostic_lite::tokio::TokioRuntime;
