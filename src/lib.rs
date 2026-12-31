#![doc = include_str!("../README.md")]
//!
//! # Caller code
//!
//! A team runs code that is not its own inside its own work. This is the contract between the two,
//! and every type of this crate that takes such code in links here. **Caller code** is:
//!
//! - what you implement: [`Build`] and [`AsyncBuild`]; [`Work`], [`AsyncWork`], [`Pipelined`] and
//!   [`AsyncPipelined`], a [`fingerprint`](Work::fingerprint) and a [`finish`](Work::finish)
//!   included; [`Claim`]; [`Downstream`], and its `clone`;
//!   [`Observer`]; [`keyed::Placer::place`]; the closure of [`keyed::Producer::release`]; a key's
//!   `Hash` and `Eq`, a scope's `Ord`, and a stream state's `Default`; the `Display` of a build's
//!   error and of a fault; and a lane vocabulary's methods;
//! - the drop of every value of yours that a team holds: an item, an output, an answer, a claim, its
//!   origin, a member's state, what a `prepare` made, a stream's state, a key, a scope, a placer, an
//!   error, a fault, a panic's payload, a request, a response, a clone of the downstream, the build
//!   and the observer;
//! - a [`Waker`](core::task::Waker)'s `wake`, `wake_by_ref`, `clone` and `drop`: that of a task
//!   that waits on a team, and that of a body that polls an awaited door, or waits for a stop;
//! - the doors of the [`runtime`] that a team runs on: `spawn`, `spawn_blocking`,
//!   `abort`, `detach`, and its timers;
//! - with the feature `tracing`, the process's `tracing` subscriber, which is told each event of a
//!   team, and is bound as an [`Observer`] is.
//!
//! ## What a team guarantees
//!
//! **Its own words come first.**
//!
//! - The word that a wake, a mark, a reply or an event announces is written before that call is
//!   made. A claim that is settled reads settled at every door before its
//!   [`settle`](Claim::settle) runs, and a content that is blamed is quarantined before its caller
//!   hears so. A [`Snapshot`] is not such a word: one that is read inside
//!   [`observe`](Observer::observe) may not show that event yet.
//! - Inside one act, a team makes the wakes, the replies and the marks that it owes before it drops
//!   a value of yours. An act is one settle with its mark, one step of a door, one reclaim of a
//!   member, one pass, or a stop's finish; a turn deals with its items one act after another, and an
//!   `emit` whose downstream panicked drops that clone in one step, and gives its item up in the
//!   next. There is one exception. A handle on a team's input, which is a [`pooled::Producer`], a
//!   [`keyed::Producer`], a [`Requests`], a permit or a reserve, gives back what it holds in its
//!   drop, and that drop may be the last one that keeps the team's observer: a caller team lets
//!   such a handle go where its service is owed it, and that may come before a wake or a reply of
//!   its own.
//! - A team's clone of a waker is dropped as soon as it was woken, or replaced, and a later reply of
//!   the same act may come after that drop.
//! - A piece of caller code that returns, or panics, keeps no later one from running.
//!
//! **It holds nothing of its own meanwhile.** No caller code runs while a team holds one of its own
//! locks, or while its state is half updated: so caller code may call into a team, its own
//! included. Two exceptions stand: a lane vocabulary's methods run under the channel's lock and,
//! where a request starts, under a lock of the team's; and a key's `Eq` and a scope's `Ord` run
//! under a keyed team's stream table's lock. Both are pure, and call nothing.
//!
//! **It catches a panic,** and tells the observer, as [`Event::CallbackPanicked`] or as the loss
//! that it caused. Where nobody is left to be told, the panic is disposed of. So is the panic of a
//! waker that the team's channel wakes while another panic unwinds: the observer hears of the
//! wakers that the team itself calls. These are not caught:
//!
//! - [`Claim::origin`], and the clone of what it answers: they are part of the caller's own `send`,
//!   and their panic goes on through it once what the send was given is let go;
//! - a key's `Hash` or `Eq`, a scope's `Ord`, [`keyed::Placer::place`], or the closure of
//!   [`keyed::Producer::release`], whose panic goes on through the caller's own call, leaving the
//!   stream table as it was;
//! - a lane vocabulary's methods, whose panic goes on through the call that read the lane, but
//!   inside a member's take, where the team catches what a take raises;
//! - a panic of the waker that a future of this crate was polled with, which goes on through that
//!   poll once what the future held out is let go.
//!
//! ## What you must ensure
//!
//! **Caller code does not wait for a team's further progress.** It may wait for no item, reply,
//! stop, room or event of a team that runs it, whose thread or task it holds meanwhile. That
//! includes the very operation that runs it: another value's drop, or a later wake, that the team
//! is still to run there. No order that a team could choose makes such a wait safe in general: it
//! may never end. The doors of a turn, and of a [`finish`](AsyncWork::finish), are no such wait: an
//! awaited door, and [`AsyncTurn::stopping`] or [`AsyncTail::stopping`], which end as an aborting
//! stop begins. No stop waits for that wait itself; a graceful stop waits for the call that holds
//! it.
//!
//! Four kinds of caller code are bound more tightly. A waker calls into no team and no channel, as
//! [`pooled::Producer`] says. A [`Claim::settle`] and an [`Observer::observe`] do not block.
//! Neither does the drop of a [`Downstream`]'s clone, since another may wait for the room that it
//! holds: beside a waker and a handle on a team's input, it is the one value of yours that a team's
//! supervisor drops on its own task, as the last thing of a pass or of a reclaim, and at a finish
//! once the report is out. A [`Reorder`] holds outputs and origins of yours, and drops with its
//! last clone what it still holds: there, their drops do not block either. It leaves every other to
//! a thread of the runtime's blocking pool, while the runtime runs the team. And a runtime whose
//! `abort` drops a parked future at once runs that member's destructors, a body's locals among
//! them, on the team's supervisor's task: they hold every decision of the team until they return.
//!
//! **Work that blocks belongs on the blocking pool.** The supervisor measures the stall timeout by
//! the runtime's timers (see [`runtime`]). On Tokio's multi-thread runtime, a task that blocks its
//! thread can stop those timers even while other threads are free, until anything else wakes the
//! runtime: if the blocked worker last held the shared time driver and the other workers parked
//! without it, no timer fires until another wake arrives. Tokio has `enable_eager_driver_handoff`,
//! behind `tokio_unstable`.
//!
//! # A team's events in `tracing`
//!
//! With the feature `tracing`, each event of a team is told to the process's `tracing` subscriber,
//! and then to the team's [`Observer`]: neither keeps the other from hearing. An event reaches the
//! subscriber that is current on the thread that tells it: the global one on a team's own threads.
//! A subscriber that is set for one thread alone hears what that thread tells, and no more.
//!
//! Each event stands in a span `team`, which holds the team's label. The span is made at the
//! launch, by the subscriber that is current there: one that is installed later hears the events
//! with no span.
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, allow(unused_attributes))]
#![deny(missing_docs)]
#![forbid(unsafe_code)]

#[cfg(all(loom, not(feature = "loom")))]
compile_error!("`--cfg loom` builds fairlane on loom, which needs resident's `loom` feature");

/// The lane channel a team is built on, whole: a caller needs no dependency of its own on it, and
/// its derive is pointed here with `#[fairlane(crate = "resident::fairlane")]`.
pub use ::fairlane;

/// The text type of the public API: exported so that a caller names it without a dependency of
/// their own.
///
/// ```rust
/// use core::num::NonZeroUsize;
/// use resident::{Limit, TeamOptions, Utf8Bytes, Width};
///
/// let options = TeamOptions::new(
///   "workers",
///   Width::Fixed(NonZeroUsize::MIN),
///   Limit::Unlimited,
///   Limit::Unlimited,
/// );
/// let label: &Utf8Bytes = options.label();
/// assert_eq!(label.as_str(), "workers");
/// ```
pub use packvec::Utf8Bytes;

pub mod pooled;

pub mod keyed;

pub mod pipelined;

pub mod runtime;

#[cfg(feature = "replay")]
#[cfg_attr(docsrs, doc(cfg(feature = "replay")))]
pub mod replay;

#[cfg(all(feature = "test-util", not(loom)))]
#[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
pub mod test_util;

pub use options::{
  AboveCeiling, DEFAULT_BACKOFF, DEFAULT_BATCH, DEFAULT_MAX_BACKOFF, DEFAULT_QUARANTINE,
  DEFAULT_RELEASED_SCOPES, DEFAULT_RESTART_LIMIT, DEFAULT_SAMPLE_PERIOD, DEFAULT_STALL_NOTICE,
  Effective, Limit, Machine, Override, ParseLimitError, Priority, ResolveError, Share, TeamLane,
  TeamOptions, Tier, Tiered, Width,
};

pub use team::{
  Activity, BuildFailure, Deadline, Grace, LaneSnapshot, LaunchFailure, LiveOptions, MemberFailure,
  MemberSnapshot, MemberState, Parts, Phase, Shutdown, Snapshot, Staffed, Team, Unstaffed,
};

pub use member::{Generation, Member, MemberIndex};

pub use build::{AsyncBuild, Build, Unbuilt};

pub use work::{AlreadySettled, AsyncTurn, AsyncWork, EmitError, Fault, Fingerprint, Turn, Work};

pub use pipelined::body::{AsyncPipelined, Pipelined};

pub use tail::{AsyncTail, Tail};

pub use permit::{OwnedPermit, Permit, Refused, Returned, TryRefused};

pub use claim::Claim;

pub use outcome::{Displacement, Outcome, OutcomeKind, Unanswered};

pub use downstream::{Downstream, DownstreamClosed, Fate, Parent};

pub use reorder::{Arrival, Reorder};

pub use requests::{Calls, Reply, RequestError, Requests, Service, ServiceReply, ServiceRequests};

pub use event::{
  Built, CallbackKind, CallbackPanic, Death, DeathCause, Defect, Event, Loss, LossKind, LossReport,
  Observer, Reassignment, Retirement, RetirementCause, ShutdownReport, Stall, Stopping, Watch,
};

mod acts;
mod after;
mod between;
mod body;
mod build;
mod catch;
mod cell;
mod claim;
mod downstream;
mod driver;
mod entry;
mod envelope;
mod event;
mod fact;
mod flusher;
mod heartbeat;
mod held;
mod intake;
mod launch;
mod ledger;
mod lists;
mod member;
mod options;
mod outcome;
mod park;
mod permit;
mod policy;
mod quarantine;
mod record;
mod reorder;
mod requests;
#[cfg(all(feature = "test-util", not(loom)))]
mod stepper;
mod stop;
mod streams;
mod supervisor;
mod sync;
mod table;
mod tail;
mod team;
#[cfg(feature = "tracing")]
mod traced;
mod ways;
mod work;

#[cfg(test)]
mod fixtures;
#[cfg(all(test, loom))]
mod models;
#[cfg(all(test, not(loom)))]
mod sim;
#[cfg(all(test, feature = "test-util", not(loom)))]
mod wiring;
