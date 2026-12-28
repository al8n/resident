//! One ordered log of what a team told its claims, its observer, and its downstream.

use core::{
  fmt,
  task::{Context, Poll},
};
use std::sync::{Arc, Mutex, OnceLock};

use super::lock;
use crate::{
  Claim, Downstream, DownstreamClosed, Event, Fate, Observer, Outcome, OutcomeKind, Parent,
};

/// One claim's outcome, as its [`settle`](Claim::settle) was called: what its item was filed
/// under, and the outcome's name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settlement<O> {
  origin: O,
  outcome: OutcomeKind,
}

impl<O> Settlement<O> {
  /// What the settled item was filed under.
  pub const fn origin(&self) -> &O {
    &self.origin
  }

  /// The outcome's name.
  pub const fn outcome(&self) -> OutcomeKind {
    self.outcome
  }

  /// One claim's recorded settlement.
  pub(crate) const fn new(origin: O, outcome: OutcomeKind) -> Self {
    Self { origin, outcome }
  }
}

/// One mark that carries a fate, as the downstream was told it: what its item was filed under, and
/// the fate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Passage<O> {
  origin: O,
  fate: Fate,
}

impl<O> Passage<O> {
  /// What the marked item was filed under.
  pub const fn origin(&self) -> &O {
    &self.origin
  }

  /// What became of the item.
  pub const fn fate(&self) -> Fate {
    self.fate
  }

  /// One downstream mark's recorded passage.
  pub(crate) const fn new(origin: O, fate: Fate) -> Self {
    Self { origin, fate }
  }
}

/// One line of a [`Recorder`]'s log.
#[derive(Debug, Clone, PartialEq, Eq, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Record<O> {
  /// A claim was settled.
  Settled(Settlement<O>),
  /// The observer heard an event.
  Observed(Event),
  /// The downstream was told [`begun`](Downstream::begun), of the item filed so.
  Begun(O),
  /// The downstream was told [`requeued`](Downstream::requeued).
  Requeued(O),
  /// The downstream took an output in.
  Sent(O),
  /// The downstream was told [`settled`](Downstream::settled).
  Passed(Passage<O>),
}

/// One ordered log of what a team told its claims, its observer, and its downstream.
///
/// A clone shares the same log. Every record is written before the wrapped call runs, except
/// [`Record::Sent`], which is written after [`Downstream::send`] returns `Ok(())` so an output
/// that was handed back is not recorded; another thread's record may therefore stand between an
/// output's going and its `Sent` line.
pub struct Recorder<O> {
  log: Arc<Mutex<Vec<Arc<Record<O>>>>>,
}

impl<O> Clone for Recorder<O> {
  fn clone(&self) -> Self {
    Self {
      log: Arc::clone(&self.log),
    }
  }
}

impl<O> Default for Recorder<O> {
  fn default() -> Self {
    Self::new()
  }
}

impl<O> fmt::Debug for Recorder<O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let entries = lock(&self.log).len();
    f.debug_struct("Recorder")
      .field("entries", &entries)
      .finish_non_exhaustive()
  }
}

impl<O> Recorder<O> {
  /// An empty recorder.
  pub fn new() -> Self {
    Self {
      log: Arc::new(Mutex::new(Vec::new())),
    }
  }

  /// Wraps a claim, an observer, or a downstream so its calls write to this log.
  pub fn record<T>(&self, inner: T) -> Recorded<T, O> {
    Recorded {
      inner,
      log: self.clone(),
      origin: OnceLock::new(),
    }
  }

  /// Appends one record, allocating outside the lock so no caller code runs under it.
  fn push(&self, record: Record<O>) {
    let entry = Arc::new(record);
    lock(&self.log).push(entry);
  }

  /// Clones the [`Arc`] handles under the lock so callers clone values after releasing it.
  fn snapshot(&self) -> Vec<Arc<Record<O>>> {
    lock(&self.log).clone()
  }

  /// Every [`Event`] recorded from the observer, in order.
  pub fn events(&self) -> Vec<Event> {
    let entries = self.snapshot();
    entries
      .iter()
      .filter_map(|entry| match entry.as_ref() {
        Record::Observed(event) => Some(event.clone()),
        _ => None,
      })
      .collect()
  }
}

impl<O: Clone> Recorder<O> {
  /// Every recorded line, in order.
  pub fn records(&self) -> Vec<Record<O>> {
    let entries = self.snapshot();
    entries.iter().map(|entry| (**entry).clone()).collect()
  }

  /// Every settled claim's `(origin, outcome)` pair, in order.
  pub fn outcomes(&self) -> Vec<(O, OutcomeKind)> {
    let entries = self.snapshot();
    entries
      .iter()
      .filter_map(|entry| match entry.as_ref() {
        Record::Settled(settlement) => Some((settlement.origin().clone(), settlement.outcome())),
        _ => None,
      })
      .collect()
  }
}

impl<O: Send + Sync + 'static> Observer for Recorder<O> {
  fn observe(&self, event: &Event) {
    self.push(Record::Observed(event.clone()));
  }
}

/// A claim, observer, or downstream wrapped by [`Recorder::record`].
///
/// A claim that is dropped unsettled writes no line: `Recorded` has no drop of its own. Cloning a
/// `Recorded` downstream starts the clone with an empty cached origin.
pub struct Recorded<T, O> {
  inner: T,
  log: Recorder<O>,
  origin: OnceLock<O>,
}

impl<T, O> Recorded<T, O> {
  #[cfg(test)]
  pub(crate) fn has_origin(&self) -> bool {
    self.origin.get().is_some()
  }
}

impl<T: Clone, O> Clone for Recorded<T, O> {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      log: self.log.clone(),
      origin: OnceLock::new(),
    }
  }
}

impl<T: fmt::Debug, O> fmt::Debug for Recorded<T, O> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Recorded")
      .field("inner", &self.inner)
      .field("log", &self.log)
      .finish_non_exhaustive()
  }
}

impl<G: Claim> Claim for Recorded<G, G::Origin> {
  type Answer = G::Answer;
  type Fault = G::Fault;
  type Origin = G::Origin;

  fn origin(&self) -> Self::Origin {
    self.origin.get_or_init(|| self.inner.origin()).clone()
  }

  fn is_withdrawn(&self) -> bool {
    self.inner.is_withdrawn()
  }

  fn settle(mut self, outcome: Outcome<Self::Answer, Self::Fault>) {
    let origin = self.origin.take().unwrap_or_else(|| self.inner.origin());
    let kind = outcome.kind();
    self
      .log
      .push(Record::Settled(Settlement::new(origin, kind)));
    self.inner.settle(outcome);
  }
}

impl<V: Observer, O: Send + Sync + 'static> Observer for Recorded<V, O> {
  fn observe(&self, event: &Event) {
    self.log.push(Record::Observed(event.clone()));
    self.inner.observe(event);
  }
}

impl<D, O, Out> Downstream<O, Out> for Recorded<D, O>
where
  D: Downstream<O, Out>,
  O: Clone + Send + Sync + 'static,
{
  fn poll_ready(
    &mut self,
    cx: &mut Context<'_>,
    parent: Parent<'_, O>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    self.inner.poll_ready(cx, parent)
  }

  fn send(&mut self, parent: Parent<'_, O>, output: Out) -> Result<(), DownstreamClosed<Out>> {
    self.inner.send(parent, output)?;
    self.log.push(Record::Sent(parent.origin().clone()));
    Ok(())
  }

  fn begun(&mut self, parent: Parent<'_, O>) {
    self.log.push(Record::Begun(parent.origin().clone()));
    self.inner.begun(parent);
  }

  fn requeued(&mut self, parent: Parent<'_, O>) {
    self.log.push(Record::Requeued(parent.origin().clone()));
    self.inner.requeued(parent);
  }

  fn settled(&mut self, parent: Parent<'_, O>, fate: Fate) {
    self
      .log
      .push(Record::Passed(Passage::new(parent.origin().clone(), fate)));
    self.inner.settled(parent, fate);
  }

  fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    self.inner.poll_flush(cx)
  }
}
