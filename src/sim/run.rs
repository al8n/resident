//! A seeded run: at each step a generator of the `Sim`'s own picks who moves next, among those that
//! can; where nobody can, time passes to the next armed timer, or to the run's next act, whichever
//! is earlier. Its producers wait for room where their lane is full.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};
use std::{collections::VecDeque, sync::Arc, task::Waker};

use fairlane::{Lane as _, Moment, ReserveOwned, TryReserveError};
use proptest::{
  prelude::{Just, Strategy},
  prop_oneof,
};

use super::{
  Message, Plan, Policy, Sim,
  field::{Field, KeyedField, KeyedSimProducer, PoolField, Trace, WindowField},
};
use crate::{
  MemberIndex, OwnedPermit, Priority, Refused, Stopping, TryRefused,
  envelope::Envelope,
  fixtures::{Item, Ticket},
  keyed::{Address, Mobility},
  park::MemberWaker,
  pooled,
  pooled::Band,
  streams::StreamId,
};

/// A generator of the `Sim`'s own: a few lines of arithmetic, seeded, the same on every machine.
pub(super) struct Draw(u64);

impl Draw {
  pub(super) const fn new(seed: u64) -> Self {
    Self(seed)
  }

  /// The next number.
  pub(super) const fn number(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  /// A number below `count`, which is not zero.
  pub(super) fn below(&mut self, count: usize) -> usize {
    let count = u64::try_from(count).expect("a count fits in 64 bits");
    usize::try_from(self.number() % count).expect("a number below a count fits in memory")
  }
}

/// Boxed pending keyed reserve future held by a simulator producer.
type KeyedReserveFuture =
  Pin<Box<dyn Future<Output = Result<OwnedPermit<Item, Ticket, Priority>, Refused>>>>;

/// Waiting reserve held by a simulator producer across polls.
enum ReserveSlot {
  None,
  Pooled(ReserveOwned<Message, Band<Priority>, Policy>),
  Keyed(KeyedReserveFuture),
}

/// A producer of the tests': it sends one item, and waits for room where its lane or stream queue
/// is full. Its claim goes back to it unsent where the team refuses it, or its lane/stream closes.
pub(super) struct Producer {
  id: u64,
  lane: Priority,
  /// The claim, until it is sent.
  ticket: Option<Ticket>,
  member: Arc<MemberWaker>,
  waker: Waker,
  reserve: ReserveSlot,
  done: bool,
}

impl Producer {
  pub(super) const fn id(&self) -> u64 {
    self.id
  }

  pub(super) const fn lane(&self) -> Priority {
    self.lane
  }

  /// Whether it can make a step: its first door is still to come, or its wait was woken.
  pub(super) fn can_move(&self) -> bool {
    !self.done && (matches!(self.reserve, ReserveSlot::None) || self.member.run().is_woken())
  }
}

/// What a seeded run does at its moments, beside what its team does.
#[derive(Debug, Clone, Copy)]
pub(super) enum Timed {
  /// A producer sends the item to the lane.
  Send(Priority, u64),
  /// Reserves capacity for `id` on `lane` and holds the permit until [`Self::DropHeld`], or
  /// [`Self::SendHeld`].
  Reserve(Priority, u64),
  /// Drops any held permit for `id` unsent.
  DropHeld(u64),
  /// Sends the item `id` through any permit held for it.
  SendHeld(u64),
  /// Gives up `key`'s newest stream under `scope`.
  GiveUp(u64, Option<u64>),
  /// Releases every stream covered by `scope`.
  ReleaseScope(u64),
  /// The node below takes one output.
  Drain,
  /// The input ends.
  EndInput,
  /// A graceful stop, with no deadline.
  Graceful,
  /// An aborting stop, with that grace.
  Abort(Duration),
}

/// A seeded run's own acts, and its bounds.
pub(super) struct Script {
  /// Each act, at its moment; those of one moment in their order.
  pub(super) acts: Vec<(Moment, Timed)>,
  /// The count of steps the run must end within.
  pub(super) steps: u64,
  /// The member, and the count of its steps after the launch's `Staff`, after which its
  /// generation is frozen; with it, the input ends at the first period at or after the freeze's
  /// moment, the stall timeout and two sample periods, and after the last send.
  pub(super) freeze: Option<(MemberIndex, u64)>,
}

/// How a graceful stop ends a drawn run, while its producers hold permits.
#[derive(Debug, Clone)]
pub(super) struct DrawnStop {
  /// The second it begins in.
  second: u64,
  /// An abort that comes so many seconds behind it, with its grace in seconds.
  abort: Option<(u64, u64)>,
  /// What the producer of each item does, in the order of their ids: one for each of the 12 items
  /// that a drawn run has at most.
  holds: Vec<Hold>,
}

/// What a producer does with an item that its run sends.
#[derive(Debug, Clone, Copy)]
enum Hold {
  /// It sends the item as it comes.
  Never,
  /// It holds a permit for so many seconds, and then sends the item through it.
  Sent(u64),
  /// It holds a permit for so many seconds, and then drops it.
  Dropped(u64),
  /// It holds a permit past the run's end.
  ForGood,
}

/// A graceful stop of a drawn run: about half of what the run sends has its permit held.
pub(super) fn drawn_stop() -> impl Strategy<Value = DrawnStop> {
  let hold = prop_oneof![
    4 => Just(Hold::Never),
    1 => (1..=9_u64).prop_map(Hold::Sent),
    1 => (1..=9_u64).prop_map(Hold::Dropped),
    2 => Just(Hold::ForGood),
  ];
  (
    2..=9_u64,
    proptest::option::of((0..=2_u64, 0..=2_u64)),
    proptest::collection::vec(hold, 12),
  )
    .prop_map(|(second, abort, holds)| DrawnStop {
      second,
      abort,
      holds,
    })
}

impl Script {
  /// The same run, but that its input does not end: `stop` ends it.
  pub(super) fn stopped(self, stop: &DrawnStop) -> Self {
    let after = |at: Moment, seconds: u64| {
      let nanos = Duration::from_secs(seconds).as_nanos();
      Moment::from_nanos(at.as_nanos() + u64::try_from(nanos).expect("seconds in nanoseconds"))
    };
    let mut acts = Vec::with_capacity(self.acts.len() + stop.holds.len() + 2);
    for (at, act) in self.acts {
      let Timed::Send(lane, id) = act else {
        if !matches!(act, Timed::EndInput) {
          acts.push((at, act));
        }
        continue;
      };
      let nth = usize::try_from(id - 1).expect("an id fits in memory");
      let then = match stop.holds[nth] {
        Hold::Never => {
          acts.push((at, act));
          continue;
        }
        Hold::Sent(seconds) => Some((after(at, seconds), Timed::SendHeld(id))),
        Hold::Dropped(seconds) => Some((after(at, seconds), Timed::DropHeld(id))),
        Hold::ForGood => None,
      };
      acts.push((at, Timed::Reserve(lane, id)));
      acts.extend(then);
    }
    let begins = after(Moment::default(), stop.second);
    acts.push((begins, Timed::Graceful));
    if let Some((seconds, grace)) = stop.abort {
      acts.push((
        after(begins, seconds),
        Timed::Abort(Duration::from_secs(grace)),
      ));
    }
    acts.sort_by_key(|&(at, _)| at);
    Self { acts, ..self }
  }
}

/// Who makes the next step.
#[derive(Debug, Clone, Copy)]
enum Mover {
  Driver,
  Member(usize),
  Flusher,
  Guard,
  Producer(usize),
  Service,
}

/// What a producer's door did.
pub(super) enum Door {
  /// The item was committed.
  Sent,
  /// The claim went back to its producer.
  HandedBack,
  /// The producer waits for room.
  Waits,
}

/// What a keyed producer's step did.
pub(super) enum KeyedStep {
  /// The item was committed to `stream_id`.
  Sent(StreamId),
  /// The claim went back to its producer.
  HandedBack,
  /// The producer waits for room in its stream's queue.
  Waits,
}

impl Producer {
  pub(super) fn step_pooled(&mut self, tx: Option<&super::SimSender>, plan: &Plan) -> Door {
    let (id, lane) = (self.id, self.lane);
    match tx {
      None => Door::HandedBack,
      Some(tx) => match &mut self.reserve {
        ReserveSlot::None => match tx.try_reserve(Band::Work(lane)) {
          Ok(permit) => {
            let ticket = self.ticket.take().expect("a producer sends its claim once");
            let envelope = Envelope::new(plan.item(id), ticket);
            assert!(
              pooled::send(permit, envelope).is_ok(),
              "a permit of a caller's lane sends"
            );
            Door::Sent
          }
          Err(TryReserveError::Full) => {
            self.reserve = ReserveSlot::Pooled(tx.reserve_owned(Band::Work(lane)));
            self.member.run().wake();
            Door::Waits
          }
          Err(TryReserveError::Closed) => Door::HandedBack,
        },
        ReserveSlot::Pooled(reserve) => {
          self.member.run().enter();
          let polled = Pin::new(reserve).poll(&mut Context::from_waker(&self.waker));
          self.member.run().leave();
          match polled {
            Poll::Ready(Ok(permit)) => {
              let ticket = self.ticket.take().expect("a producer sends its claim once");
              let envelope = Envelope::new(plan.item(id), ticket);
              assert!(
                pooled::send_owned(permit, envelope).is_ok(),
                "a permit of a caller's lane sends"
              );
              Door::Sent
            }
            Poll::Ready(Err(_)) => Door::HandedBack,
            Poll::Pending => Door::Waits,
          }
        }
        ReserveSlot::Keyed(_) => unreachable!("pooled producer never holds a keyed reserve"),
      },
    }
  }

  pub(super) fn step_keyed(
    &mut self,
    producer: &KeyedSimProducer,
    address: &Address<u64, u64>,
    lane: Priority,
    plan: &Plan,
  ) -> KeyedStep {
    let id = self.id;
    match &mut self.reserve {
      ReserveSlot::None => match producer.try_reserve(address, lane) {
        Ok(permit) => {
          let stream_id = permit
            .stream_id()
            .expect("a keyed permit carries its stream id");
          let ticket = self.ticket.take().expect("a producer sends its claim once");
          match permit.send(plan.item(id), ticket) {
            Ok(()) => KeyedStep::Sent(stream_id),
            Err(_) => KeyedStep::HandedBack,
          }
        }
        Err(TryRefused::Full) => {
          self.reserve = ReserveSlot::Keyed(Box::into_pin(Box::new(
            producer.reserve_owned(address, lane),
          )));
          self.member.run().wake();
          KeyedStep::Waits
        }
        Err(TryRefused::Refused(_)) => KeyedStep::HandedBack,
      },
      ReserveSlot::Keyed(reserve) => {
        self.member.run().enter();
        let polled = reserve.as_mut().poll(&mut Context::from_waker(&self.waker));
        self.member.run().leave();
        match polled {
          Poll::Ready(Ok(permit)) => {
            let stream_id = permit
              .stream_id()
              .expect("a keyed permit carries its stream id");
            let ticket = self.ticket.take().expect("a producer sends its claim once");
            match permit.send(plan.item(id), ticket) {
              Ok(()) => KeyedStep::Sent(stream_id),
              Err(_) => KeyedStep::HandedBack,
            }
          }
          Poll::Ready(Err(_)) => KeyedStep::HandedBack,
          Poll::Pending => KeyedStep::Waits,
        }
      }
      ReserveSlot::Pooled(_) => unreachable!("keyed producer never holds a pooled reserve"),
    }
  }
}

impl<F: Field> Sim<F> {
  /// A producer that sends the item `id` to `lane`: its claim is made now, and its item is
  /// committed by its first door where its lane or stream queue has room, or once room is made.
  pub(super) fn produce(&mut self, lane: Priority, id: u64) {
    let (ticket, stub) = Ticket::new(id, &self.log);
    if self.plan.withdrawn(id) {
      stub.let_go();
      self.withdrawn.insert(id);
    }
    self.stubs.insert(id, stub);
    self.lanes.insert(id, lane.index());
    // Until it is committed, its claim is in its producer's hands.
    self.unsent.insert(id);
    let member = MemberWaker::task();
    let waker = Waker::from(Arc::clone(&member));
    self.producers.push(Producer {
      id,
      lane,
      ticket: Some(ticket),
      member,
      waker,
      reserve: ReserveSlot::None,
      done: false,
    });
  }

  /// One step of waiting producer `p`, dispatched through `self.field`.
  pub(super) fn step_any_producer(&mut self, p: usize) -> bool {
    if !self.producers[p].can_move() {
      return false;
    }
    let id = self.producers[p].id;
    let door = self
      .field
      .step_producer(&mut self.producers[p], &self.plan, self.refused);
    self.drain_heard();
    match door {
      Door::Sent => {
        self.producers[p].done = true;
        self.producers[p].reserve = ReserveSlot::None;
        self.unsent.remove(&id);
        self.unsettled.insert(id);
        self.note_commits();
      }
      Door::HandedBack => {
        let producer = &mut self.producers[p];
        producer.done = true;
        producer.reserve = ReserveSlot::None;
        producer.ticket = None;
      }
      Door::Waits => {}
    }
    self.steps += 1;
    true
  }

  /// Whether the driver can make a step: an action of its answer waits, or an input does.
  fn driver_can_move(&self) -> bool {
    !self.done
      && (!self.answer.is_empty()
        || !self.chain.is_empty()
        || !self.owed.is_empty()
        || !self.inputs.is_empty()
        || !self.facts.is_empty()
        || self.due.is_some())
  }

  /// Whether the flusher can make a step: its flag is raised.
  fn flusher_can_move(&self) -> bool {
    !self.flusher_ended
      && self.flusher.cell().standing().is_some()
      && self.flusher.words().is_raised()
  }

  /// Every actor that can make a step now.
  fn movers(&mut self) -> Vec<Mover> {
    let mut movers = Vec::new();
    if self.driver_can_move() {
      movers.push(Mover::Driver);
    }
    for g in 0..self.gens.len() {
      if self.can_move(g) {
        movers.push(Mover::Member(g));
      }
    }
    if self.flusher_can_move() {
      movers.push(Mover::Flusher);
    }
    if !self.guard.is_empty() {
      movers.push(Mover::Guard);
    }
    for (p, producer) in self.producers.iter().enumerate() {
      if producer.can_move() {
        movers.push(Mover::Producer(p));
      }
    }
    if self
      .service
      .as_ref()
      .is_some_and(super::SimService::can_serve)
    {
      movers.push(Mover::Service);
    }
    movers
  }

  /// One step of `mover`, and the audit after it.
  fn move_one(&mut self, mover: Mover) {
    match mover {
      Mover::Driver => {
        self.driver_step();
        self.audit("the driver");
      }
      Mover::Member(g) => {
        self.member_step(g);
        self.audit("a member");
      }
      Mover::Flusher => {
        self.flusher_step();
        self.audit("the flusher");
      }
      Mover::Guard => {
        self.guard_step();
        self.audit("the guard");
      }
      Mover::Producer(p) => {
        self.step_any_producer(p);
        self.audit("a producer");
      }
      Mover::Service => {
        self.service_step();
        self.audit("the service");
      }
    }
  }

  /// Does one act of a run's own.
  fn perform(&mut self, act: Timed) {
    match act {
      Timed::Send(lane, id) => self.produce(lane, id),
      Timed::Reserve(lane, id) => {
        let (ticket, stub) = Ticket::new(id, &self.log);
        if self.plan.withdrawn(id) {
          stub.let_go();
          self.withdrawn.insert(id);
        }
        self.stubs.insert(id, stub);
        self.lanes.insert(id, lane.index());
        self.unsent.insert(id);
        self.field.reserve_held(&self.plan, lane, id, ticket);
        self.drain_heard();
        self.audit("a producer");
      }
      Timed::DropHeld(id) => {
        self.field.drop_held(id);
        self.drain_heard();
        self.audit("a producer");
      }
      Timed::SendHeld(id) => {
        let sent = self.field.send_held(&self.plan, id);
        self.drain_heard();
        if sent {
          self.unsent.remove(&id);
          self.unsettled.insert(id);
          self.note_commits();
        }
        self.audit("a producer");
      }
      Timed::GiveUp(key, scope) => {
        self.field.give_up_key(key, scope);
        self.drain_heard();
        self.audit("a producer");
      }
      Timed::ReleaseScope(scope) => {
        self.field.release_scope(scope);
        self.drain_heard();
        self.audit("a producer");
      }
      Timed::Drain => self.below.drain(1),
      Timed::EndInput => self.end_input(),
      Timed::Graceful => self.stop(Stopping::Graceful, None),
      Timed::Abort(grace) => self.stop(Stopping::Aborting, Some(grace)),
    }
  }

  /// Where a run's input ends by its freeze: at the first period at or after the freeze's moment,
  /// the stall timeout and two sample periods; at period 8, where nobody was frozen; and after the
  /// last send.
  fn end_by_freeze(&self, last_send: Moment) -> Moment {
    let period =
      u64::try_from(self.plan.sample_period.as_nanos()).expect("a period in nanoseconds");
    let due = match self.frozen_moments().first() {
      Some(&frozen) => {
        let silence = self.plan.stall_timeout + self.plan.sample_period * 2;
        let silence = u64::try_from(silence.as_nanos()).expect("a silence in nanoseconds");
        (frozen.as_nanos() + silence).div_ceil(period) * period
      }
      None => 8 * period,
    };
    Moment::from_nanos(due).max(last_send)
  }

  /// Drives an already-constructed `sim` through `script` with deterministic `seed`.
  fn run_with(mut sim: Self, script: Script, seed: u64) -> Self {
    let Script {
      acts,
      steps,
      freeze,
    } = script;
    sim.start();
    let mut draw = Draw::new(seed);
    let mut acts = VecDeque::from(acts);
    let last_send = acts
      .iter()
      .filter(|(_, act)| {
        matches!(
          act,
          Timed::Send(..)
            | Timed::Reserve(..)
            | Timed::DropHeld(..)
            | Timed::SendHeld(..)
            | Timed::GiveUp(..)
            | Timed::ReleaseScope(..)
        )
      })
      .map(|&(at, _)| at)
      .max()
      .unwrap_or_default();
    let mut ended = freeze.is_none();
    let mut made = 0_u64;
    loop {
      let movers = sim.movers();
      if !movers.is_empty() {
        sim.move_one(movers[draw.below(movers.len())]);
        made += 1;
        assert!(
          made <= steps,
          "the run ends within {steps} steps, in {}",
          sim.label
        );
        continue;
      }
      // At rest.
      sim.read_clauses();
      if sim.done {
        break;
      }
      let timer = sim.next_timer(Moment::from_nanos(u64::MAX));
      let act = acts.front().map(|&(at, _)| at);
      let end = (!ended).then(|| sim.end_by_freeze(last_send));
      let next = [timer.map(|(_, at)| at), act, end]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or_else(|| {
          panic!(
            "the team finishes before nothing is left to happen, in {}",
            sim.label
          )
        });
      sim.set_now(next.max(sim.now));
      if let Some((timer, at)) = timer
        && at == next
      {
        sim.armed.retain(|&(armed, ..)| armed != timer);
        sim.due = Some(timer);
      } else if act == Some(next) {
        let (_, act) = acts.pop_front().expect("an act is left");
        sim.perform(act);
      } else {
        sim.end_input();
        ended = true;
      }
    }
    sim.field.drop_all_held();
    if freeze.is_some() {
      sim.finish_clause();
    }
    sim.finished();
    sim
  }
}

impl Sim<PoolField> {
  /// A seeded run of `plan`, with `script`'s own acts: at each step `seed`'s generator picks who
  /// moves next among those that can; at rest, time passes to the next armed timer, or to the
  /// next act, a timer first where the two share a moment. It reads the audit after every step,
  /// the freeze law's clauses where `script` freezes a member, and its last readings at its end.
  ///
  /// # Panics
  ///
  /// Where a reading fails, where the run does not end within `script`'s count of steps, or where
  /// nothing is left to happen and the team has not finished.
  pub(super) fn run(plan: Plan, script: Script, seed: u64, label: &str) -> Self {
    let mut sim = Self::new(plan);
    if let Some((index, count)) = script.freeze {
      sim.freeze_after(index, count);
      sim.watch_pooled_clauses(label.to_owned());
    } else {
      sim.label = label.to_owned();
    }
    Self::run_with(sim, script, seed)
  }

  /// A seeded run of `plan` with place tracing enabled, for reading landing counts.
  pub(super) fn run_traced(plan: Plan, script: Script, seed: u64, label: &str) -> Self {
    let mut sim = Self::new(plan);
    sim.trace_places();
    sim.label = label.to_owned();
    Self::run_with(sim, script, seed)
  }
}

impl<M: Mobility<Trace>> Sim<KeyedField<M>> {
  /// A seeded run of keyed `plan`, over `KeyedField<M>` with `script`'s own acts.
  pub(super) fn run_keyed(plan: Plan, script: Script, seed: u64, label: &str) -> Self {
    let mut sim = Self::keyed(plan);
    if let Some((index, count)) = script.freeze {
      sim.freeze_after(index, count);
      sim.watch_clauses(label.to_owned());
    } else {
      sim.label = label.to_owned();
    }
    Self::run_with(sim, script, seed)
  }

  /// A seeded run of keyed `plan` with place tracing enabled, for reading landing counts.
  pub(super) fn run_keyed_traced(plan: Plan, script: Script, seed: u64, label: &str) -> Self {
    let mut sim = Self::keyed(plan);
    sim.trace_places();
    sim.label = label.to_owned();
    Self::run_with(sim, script, seed)
  }
}

impl<M: Mobility<Trace>> Sim<WindowField<M>> {
  /// A seeded run of pipelined `plan`, over `WindowField<M>` with `script`'s own acts.
  pub(super) fn run_pipelined(plan: Plan, script: Script, seed: u64, label: &str) -> Self {
    let mut sim = Self::pipelined(plan);
    if let Some((index, count)) = script.freeze {
      sim.freeze_after(index, count);
      sim.watch_clauses(label.to_owned());
    } else {
      sim.label = label.to_owned();
    }
    Self::run_with(sim, script, seed)
  }

  /// A seeded run of pipelined `plan` with place tracing enabled, for reading landing counts.
  pub(super) fn run_pipelined_traced(plan: Plan, script: Script, seed: u64, label: &str) -> Self {
    let mut sim = Self::pipelined(plan);
    sim.trace_places();
    sim.label = label.to_owned();
    Self::run_with(sim, script, seed)
  }
}
