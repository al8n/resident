//! The loom models of a team's shared cells: every interleaving of two or three threads within a
//! preemption bound. Run them with
//! `RUSTFLAGS="--cfg loom" cargo test --features loom --release --lib models`.

mod cell;
mod claims;
mod entry;
mod flusher;
mod lost_batch;
mod reorder;
mod requests;
mod table;
mod team;
mod window;
mod words;

use core::{
  any::Any,
  convert::Infallible,
  marker::PhantomData,
  task::{Context, Poll, Waker},
};

use loom::sync::Arc;
use typenum::U1;

use crate::{
  Claim, Displacement, Downstream, DownstreamClosed, Member, Parent, Reassignment, Unanswered,
  acts::Acts,
  after::Spent,
  catch::Caught,
  cell::Took,
  fact::TurnKind,
  intake::{Finishing, Intake},
  member::{Filed, Opened},
  pooled::Suspects,
  ways::{Doing, Ends, Ways},
};

/// The ways of a model's team that has no source of work: a generation has no cells beside those
/// that every generation has, and no act of the driver's does anything there.
struct Bare<G>(PhantomData<fn() -> G>);

impl<G> Bare<G> {
  const fn new() -> Self {
    Self(PhantomData)
  }
}

impl<G: Claim> Ways for Bare<G> {
  type Item = ();
  type Claim = G;
  type Cells = ();
  type Intake = Self;

  fn cells(&self) {}

  fn seed(&self, _cells: &Arc<()>, _member: Member) {}

  fn suspects(&self) -> Box<dyn Suspects<(), G> + Send> {
    unreachable!("a model spawns no member through its ways")
  }

  fn enlist(&self, _cells: &(), _member: Member, _waker: &Waker, _acts: Doing<'_, Self>) {}

  fn pass_over(
    &self,
    _cells: &(),
    _member: Member,
    _acts: Doing<'_, Self>,
  ) -> Option<Reassignment> {
    None
  }

  fn depart(
    &self,
    _cells: &(),
    _member: Member,
    _outcome: Option<&Unanswered<Infallible>>,
    _acts: Doing<'_, Self>,
  ) -> Option<Reassignment> {
    None
  }

  fn shut(&self, _cells: &(), _caught: &mut Vec<Caught>) {}

  fn close(&self, _payloads: &mut Vec<Box<dyn Any + Send>>, _acts: Doing<'_, Self>) {}

  fn sweep(&self, _outcome: &Unanswered<Infallible>, _acts: Doing<'_, Self>) {}

  fn abandon(&self, _acts: Doing<'_, Self>) {}

  fn end(self) -> Ends {
    Ends {
      channel: Spent::default(),
      last: Box::new(()),
    }
  }
}

/// No model runs a member's loop over it.
impl<G: Claim> Intake for Bare<G> {
  type Item = ();
  type Claim = G;
  type Stream = ();
  type Lanes = U1;
  type Made = Infallible;
  type Seed = ();

  const STREAMS: bool = false;

  fn new((): ()) -> Self {
    Self::new()
  }

  fn poll_take(&mut self, _cx: &mut Context<'_>, _caught: &mut Vec<Caught>) -> Poll<Took> {
    Poll::Pending
  }

  fn holds(&self) -> bool {
    false
  }

  fn open(&mut self, _into: &mut Opened<'_, (), G>) -> TurnKind {
    TurnKind::Fresh
  }

  fn stream(&mut self, _caught: &mut Vec<Caught>) -> Option<&mut ()> {
    None
  }

  fn worked(&mut self, filed: Filed<G::Origin>, caught: &mut Vec<Caught>) {
    filed.let_go(caught);
  }

  fn finishing(&mut self) -> Option<Finishing<'_, Self>> {
    None
  }

  fn boundary(&mut self, _cause: Option<Displacement>, _acts: &mut dyn Acts<G>) {}

  fn let_go(&mut self, _caught: &mut Vec<Caught>) {}
}

/// A node below that takes everything, and hears nothing.
#[derive(Clone)]
struct Below;

impl<Origin, O> Downstream<Origin, O> for Below {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, Origin>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, Origin>, _: O) -> Result<(), DownstreamClosed<O>> {
    Ok(())
  }
}

/// Checks `f` under loom. The preemption bound is `LOOM_MAX_PREEMPTIONS` where it is set, else 3.
///
/// Every model spawns each of its actors and leaves the main thread only to set up and join.
/// loom 0.7 keeps one last access per atomic for its DPOR (`rt/atomic.rs`): an actor that ran on
/// the main thread before the others started had its accesses overwritten by a later actor's own
/// load, and the race between them was never explored.
fn model(f: impl Fn() + Sync + Send + 'static) {
  model_with_branches(loom::model::Builder::new().max_branches, f);
}

/// [`model`], allowing `max_branches` branches in one execution in place of loom's default.
fn model_with_branches(max_branches: usize, f: impl Fn() + Sync + Send + 'static) {
  use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  };

  let mut builder = loom::model::Builder::new();
  builder.max_branches = max_branches;
  if builder.preemption_bound.is_none() {
    builder.preemption_bound = Some(3);
  }
  let iterations = Arc::new(AtomicUsize::new(0));
  let counted = iterations.clone();
  builder.check(move || {
    counted.fetch_add(1, Ordering::Relaxed);
    f();
  });
  eprintln!(
    "loom: {} iterations, preemption bound {:?}",
    iterations.load(Ordering::Relaxed),
    builder.preemption_bound
  );
}
