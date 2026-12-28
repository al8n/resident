//! Scripted bodies: inject panics, faults, forgotten answers, stalls, and signals by item
//! coordinate.

use core::{
  fmt,
  future::Future,
  task::{Context, Poll},
};
use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use super::{Gate, lock};
use crate::{
  AlreadySettled, AsyncBuild, AsyncTail, AsyncTurn, AsyncWork, Build, EmitError, Fault,
  Fingerprint, Generation, Member, MemberIndex, Tail, Turn, Unbuilt, Work,
  claim::discard,
  member::Stepped,
  requests::RequestDrive,
  work::{Doors, Emit},
};

/// One action a [`Script`] runs when a [`Scripted`] body meets a matching item coordinate.
#[derive(Debug, Clone, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum Act {
  /// Panics with the script's message, losing the member's state.
  Panic,
  /// Returns [`Fault::Fatal`] with the script's message, losing the member's state.
  Lose,
  /// Returns [`Fault::Recoverable`] with the script's message, keeping the member's state.
  Fail,
  /// Drops the inner body's [`answer`](Turn::answer) for this item while reporting `Ok(())`,
  /// leaving the item unanswered so it reads
  /// [`Unanswered::Forgotten`](crate::Unanswered::Forgotten).
  Forget,
  /// Waits at the gate: a thread by [`Gate::wait`], a task by [`Gate::opened`].
  Stall(Gate),
  /// Opens the gate by [`Gate::open`].
  Signal(Gate),
}

/// One planned entry in a [`Script`].
struct Planned {
  act: Act,
  once: bool,
  done: bool,
}

/// What a body does, by the coordinate of the item it meets. A clone is the same script.
///
/// A coordinate's [`Ord`] runs under the script's own lock: a panic there poisons the lock, which
/// subsequent calls read through so the script stays usable.
pub struct Script<C> {
  plan: Arc<Mutex<BTreeMap<C, Vec<Planned>>>>,
}

impl<C> Clone for Script<C> {
  fn clone(&self) -> Self {
    Self {
      plan: Arc::clone(&self.plan),
    }
  }
}

impl<C> fmt::Debug for Script<C> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let coordinates = lock(&self.plan).len();
    f.debug_struct("Script")
      .field("coordinates", &coordinates)
      .finish_non_exhaustive()
  }
}

impl<C: Ord> Script<C> {
  /// An empty script that changes nothing.
  pub fn new() -> Self {
    Self {
      plan: Arc::new(Mutex::new(BTreeMap::new())),
    }
  }

  /// Appends `act` to run at every visit of `coordinate`.
  #[must_use]
  pub fn at(self, coordinate: C, act: Act) -> Self {
    self.push(
      coordinate,
      Planned {
        act,
        once: false,
        done: false,
      },
    );
    self
  }

  /// Appends `act` to run at the first visit of `coordinate` alone.
  ///
  /// It is spent at the first visit, whether or not it was done: an act of an earlier item of the
  /// same turn that ends the call spends it too.
  #[must_use]
  pub fn once(self, coordinate: C, act: Act) -> Self {
    self.push(
      coordinate,
      Planned {
        act,
        once: true,
        done: false,
      },
    );
    self
  }

  /// Looks `coordinate` up before inserting so a coordinate already in the plan is dropped after
  /// the lock is released.
  fn push(&self, coordinate: C, planned: Planned) {
    let leftover = {
      let mut plan = lock(&self.plan);
      if let Some(acts) = plan.get_mut(&coordinate) {
        acts.push(planned);
        Some(coordinate)
      } else {
        plan.insert(coordinate, vec![planned]);
        None
      }
    };
    drop(leftover);
  }

  /// Clones the acts due for `coordinate` under one hold of the lock and marks each `once` entry
  /// spent.
  ///
  /// When an act carries a stepped [`Gate`], cloning it acquires the stepper core's lock inside
  /// the script's lock; the core calls nothing out under its lock, so the order is always script
  /// then core.
  fn take(&self, coordinate: &C) -> Vec<Act> {
    let mut plan = lock(&self.plan);
    let Some(entries) = plan.get_mut(coordinate) else {
      return Vec::new();
    };
    let mut acts = Vec::new();
    for entry in entries {
      if entry.once {
        if entry.done {
          continue;
        }
        entry.done = true;
      }
      acts.push(entry.act.clone());
    }
    acts
  }

  /// Reads the acts for every item in `items` in order, before any act is executed.
  fn collect<I>(&self, items: &[I]) -> Vec<Vec<Act>>
  where
    C: for<'a> From<&'a I>,
  {
    items
      .iter()
      .map(|item| {
        let coordinate = C::from(item);
        self.take(&coordinate)
      })
      .collect()
  }
}

impl<C: Ord> Default for Script<C> {
  fn default() -> Self {
    Self::new()
  }
}

/// Turn doors wrapper that drops answers for positions noted by [`Act::Forget`] while reporting
/// `Ok(())` to the inner body.
struct Forgetting<'d, O, A> {
  doors: &'d mut (dyn Doors<O, A> + Send),
  forgotten: Vec<usize>,
}

impl<O, A> Doors<O, A> for Forgetting<'_, O, A> {
  fn is_answered(&self, at: usize) -> bool {
    self.doors.is_answered(at)
  }

  fn is_given_up(&self, at: usize) -> bool {
    self.doors.is_given_up(at)
  }

  fn is_withdrawn(&self, at: usize) -> bool {
    self.doors.is_withdrawn(at)
  }

  fn is_stopping(&self) -> bool {
    self.doors.is_stopping()
  }

  fn door_dropped(&self) {
    self.doors.door_dropped();
  }

  fn request_dropped(&self) {
    self.doors.request_dropped();
  }

  fn answer(&mut self, at: usize, answer: A) -> Result<(), AlreadySettled<A>> {
    if self.forgotten.contains(&at) {
      discard(answer);
      return Ok(());
    }
    self.doors.answer(at, answer)
  }

  fn give_up_stream(&mut self) {
    self.doors.give_up_stream();
  }

  fn emit_step(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>> {
    self.doors.emit_step(cx, emit)
  }

  fn poll_emit(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Poll<Result<(), EmitError<O>>> {
    self.doors.poll_emit(cx, emit)
  }

  fn request_step(&mut self, cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()> {
    self.doors.request_step(cx, request)
  }

  fn poll_request(&mut self, cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Poll<()> {
    self.doors.poll_request(cx, request)
  }
}

/// A [`Work`] or [`AsyncWork`] body wrapped with a [`Script`].
///
/// A script's acts run before the inner body touches any item of the turn: a fault or panic leaves
/// every item of the turn unanswered by the body, so its outcome is the supervision rule's own.
///
/// Coordinates are derived from each item by `From<&Item>`. By Rust's orphan rules, either the
/// item type or the coordinate type must be defined in the test's crate: for example, wrap a `u64`
/// in a local newtype rather than using `u64` for both.
///
/// Because scripted faults convert from `&'static str` (`W::Fault: From<&'static str>`), a body
/// whose fault type is [`Infallible`](core::convert::Infallible) cannot be scripted: give the test
/// body a fault type that `&'static str` converts into.
pub struct Scripted<W, C> {
  work: W,
  script: Script<C>,
}

impl<W: fmt::Debug, C> fmt::Debug for Scripted<W, C> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Scripted")
      .field("work", &self.work)
      .field("script", &self.script)
      .finish()
  }
}

impl<W, C> Scripted<W, C> {
  /// Wraps `work` so each turn runs `script` before delegating to `work`.
  pub const fn new(work: W, script: Script<C>) -> Self {
    Self { work, script }
  }
}

impl<W, C> Work for Scripted<W, C>
where
  W: Work,
  C: Ord + for<'a> From<&'a W::Item>,
  W::Fault: From<&'static str>,
{
  type Item = W::Item;
  type Output = W::Output;
  type Answer = W::Answer;
  type Fault = W::Fault;
  type Stream = W::Stream;

  fn work(
    &mut self,
    stream: &mut Self::Stream,
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<Self::Fault>> {
    let planned = self.script.collect(turn.items());
    let mut forgotten = Vec::new();
    for (at, acts) in planned.into_iter().enumerate() {
      for act in acts {
        match act {
          Act::Signal(gate) => gate.open(),
          Act::Stall(gate) => gate.wait(),
          Act::Forget => forgotten.push(at),
          Act::Panic => panic!("the script panicked"),
          Act::Lose => return Err(Fault::Fatal("the script lost its state".into())),
          Act::Fail => return Err(Fault::Recoverable("the script failed".into())),
        }
      }
    }
    let (items, last, doors, member, waker) = turn.split();
    let mut forgetting = Forgetting { doors, forgotten };
    let mut inner = Turn::new(items, last, &mut forgetting, member, waker);
    self.work.work(stream, &mut inner)
  }

  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    W::fingerprint(item)
  }

  fn finish(&mut self, stream: &mut Self::Stream, tail: &mut Tail<'_, Self::Output>) {
    self.work.finish(stream, tail);
  }
}

impl<W, C> AsyncWork for Scripted<W, C>
where
  W: AsyncWork + Send,
  C: Ord + Send + for<'a> From<&'a W::Item>,
  W::Item: Sync,
  W::Stream: Send,
  W::Fault: From<&'static str>,
{
  type Item = W::Item;
  type Output = W::Output;
  type Answer = W::Answer;
  type Fault = W::Fault;
  type Stream = W::Stream;

  fn work(
    &mut self,
    stream: &mut Self::Stream,
    turn: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<Self::Fault>>> + Send {
    async move {
      let planned = self.script.collect(turn.items());
      let mut forgotten = Vec::new();
      for (at, acts) in planned.into_iter().enumerate() {
        for act in acts {
          match act {
            Act::Signal(gate) => gate.open(),
            Act::Stall(gate) => gate.opened().await,
            Act::Forget => forgotten.push(at),
            Act::Panic => panic!("the script panicked"),
            Act::Lose => return Err(Fault::Fatal("the script lost its state".into())),
            Act::Fail => return Err(Fault::Recoverable("the script failed".into())),
          }
        }
      }
      let (items, last, doors, ends) = turn.split();
      let mut forgetting = Forgetting { doors, forgotten };
      let mut inner = AsyncTurn::new(items, last, &mut forgetting, ends);
      self.work.work(stream, &mut inner).await
    }
  }

  fn fingerprint(item: &Self::Item) -> Option<Fingerprint> {
    W::fingerprint(item)
  }

  fn finish(
    &mut self,
    stream: &mut Self::Stream,
    tail: &mut AsyncTail<'_, Self::Output>,
  ) -> impl Future<Output = ()> + Send {
    self.work.finish(stream, tail)
  }
}

/// What a scripted build does before it builds, or in the place of building.
#[derive(Debug, vitrina::View)]
#[view(view = none, unwrap, try_unwrap)]
#[non_exhaustive]
pub enum BuildAct<E> {
  /// The build panics, with the script's text.
  Panic,
  /// The build answers this, and the inner build is not called.
  Refuse(Unbuilt<E>),
  /// The build waits at the gate: a thread by [`Gate::wait`], a task by [`Gate::opened`].
  Stall(Gate),
  /// The build opens the gate.
  Signal(Gate),
}

impl<E> From<Unbuilt<E>> for BuildAct<E> {
  fn from(unbuilt: Unbuilt<E>) -> Self {
    Self::Refuse(unbuilt)
  }
}

/// A [`Build`] or [`AsyncBuild`] wrapped with per-member scripted actions.
///
/// Each member generation is built at most once: its actions are taken out when that member
/// builds, executed in order without holding the script's lock, and then the inner build runs
/// unless an action panicked or refused the build.
pub struct ScriptedBuild<B, E> {
  build: B,
  script: Mutex<BTreeMap<(MemberIndex, Generation), Vec<BuildAct<E>>>>,
}

impl<B: fmt::Debug, E> fmt::Debug for ScriptedBuild<B, E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let planned = lock(&self.script).len();
    f.debug_struct("ScriptedBuild")
      .field("build", &self.build)
      .field("planned", &planned)
      .finish_non_exhaustive()
  }
}

impl<B, E> ScriptedBuild<B, E> {
  /// Wraps `build` with no scripted actions.
  pub const fn new(build: B) -> Self {
    Self {
      build,
      script: Mutex::new(BTreeMap::new()),
    }
  }

  /// Appends `act` to run when `member` is built.
  #[must_use]
  pub fn at(self, member: Member, act: impl Into<BuildAct<E>>) -> Self {
    let key = (member.index(), member.generation());
    let act = act.into();
    {
      let mut script = lock(&self.script);
      script.entry(key).or_default().push(act);
    }
    self
  }

  /// Takes the scripted actions for `member`, leaving the coordinate empty.
  fn take(&self, member: Member) -> Vec<BuildAct<E>> {
    let key = (member.index(), member.generation());
    lock(&self.script).remove(&key).unwrap_or_default()
  }
}

impl<B: Build> Build for ScriptedBuild<B, B::Error>
where
  B::Error: Send + 'static,
{
  type State = B::State;
  type Error = B::Error;

  fn build(&self, member: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
    for act in self.take(member) {
      match act {
        BuildAct::Signal(gate) => gate.open(),
        BuildAct::Stall(gate) => gate.wait(),
        BuildAct::Panic => panic!("the script panicked"),
        BuildAct::Refuse(unbuilt) => return Err(unbuilt),
      }
    }
    self.build.build(member)
  }
}

impl<B: AsyncBuild> AsyncBuild for ScriptedBuild<B, B::Error>
where
  B::Error: Send + 'static,
{
  type State = B::State;
  type Error = B::Error;

  fn build(
    &self,
    member: Member,
  ) -> impl Future<Output = Result<Self::State, Unbuilt<Self::Error>>> + Send {
    async move {
      for act in self.take(member) {
        match act {
          BuildAct::Signal(gate) => gate.open(),
          BuildAct::Stall(gate) => gate.opened().await,
          BuildAct::Panic => panic!("the script panicked"),
          BuildAct::Refuse(unbuilt) => return Err(unbuilt),
        }
      }
      self.build.build(member).await
    }
  }
}
