#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, allow(unused_attributes))]
#![deny(missing_docs)]
#![forbid(unsafe_code)]

#[cfg(all(loom, not(feature = "loom")))]
compile_error!("`--cfg loom` builds fairlane on loom, which needs resident's `loom` feature");

/// The lane channel a team is built on, whole: a caller needs no dependency of its own on it, and
/// its derive is pointed here with `#[fairlane(crate = "resident::fairlane")]`.
pub use ::fairlane;

pub use build::{AsyncBuild, Build, Unbuilt};
pub use claim::Claim;
pub use downstream::{Downstream, DownstreamClosed, Fate, Parent};
pub use event::{
  Built, CallbackKind, CallbackPanic, Death, DeathCause, Defect, Event, Loss, LossKind, LossReport,
  Observer, Reassignment, Retirement, RetirementCause, ShutdownReport, Stall, Stopping, Watch,
};
pub use member::{Generation, Member, MemberIndex};
pub use options::{
  AboveCeiling, DEFAULT_BACKOFF, DEFAULT_BATCH, DEFAULT_MAX_BACKOFF, DEFAULT_QUARANTINE,
  DEFAULT_RESTART_LIMIT, DEFAULT_SAMPLE_PERIOD, DEFAULT_STALL_NOTICE, Effective, Limit, Machine,
  Override, ParseLimitError, Priority, ResolveError, Share, TeamLane, TeamOptions, Tier, Tiered,
  Width,
};
pub use outcome::{Displacement, Outcome, OutcomeKind, Unanswered};
pub use permit::{OwnedPermit, Permit, Refused, Returned, TryRefused};
pub use requests::{Calls, RequestError, Service};
pub use team::{
  Activity, BuildFailure, Deadline, Grace, LaneSnapshot, LaunchFailure, LiveOptions, MemberFailure,
  MemberSnapshot, MemberState, Parts, Phase, Shutdown, Snapshot, Staffed, Team, Unstaffed,
};
pub use work::{
  AlreadySettled, AsyncTail, AsyncTurn, AsyncWork, EmitError, Fault, Fingerprint, Tail, Turn, Work,
};

pub mod keyed;
pub mod pipelined;
pub mod pooled;
pub mod runtime;

mod build;
mod cell;
mod claim;
mod downstream;
mod driver;
mod event;
mod flusher;
mod heartbeat;
mod held;
mod ledger;
mod member;
mod options;
mod outcome;
mod park;
mod permit;
mod policy;
mod quarantine;
mod requests;
#[cfg(all(feature = "test-util", not(loom)))]
mod stepper;
mod stop;
mod streams;
mod supervisor;
mod sync;
mod team;
mod work;

#[cfg(test)]
mod fixtures;
#[cfg(all(test, loom))]
mod models;
#[cfg(all(test, not(loom)))]
mod sim;
#[cfg(all(test, feature = "test-util", not(loom)))]
mod wiring;
