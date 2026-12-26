//! One generation of one member: the real [`Loop`](crate::member::Loop) machine and real door
//! steps, driven by the `Sim`'s scripted body, gates, freezes, holds and wake counter.

use core::{
  any::Any,
  mem,
  task::{Context, Waker},
};
use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  sync::{Arc, Mutex},
};

use fairlane::Moment;
use smol_bytes::Utf8Bytes;

use super::{
  Out, SimReceiver,
  field::{Field, PoolField, TraceLog},
  plan::{Act, BuildAct, DropAct, FAIL, Gate, HookAct, LOSE, PANIC, Plan, UNBUILT},
  service::{SimSvc, UndeclaredSvc},
};
use crate::{
  Activity, AlreadySettled, CallbackKind, CallbackPanic, EmitError, Event, Fault, Member, Priority,
  Unbuilt,
  body::Given,
  cell::{DownstreamCell, LateMarks},
  claim::{Claims, LateLends, let_go},
  driver::{Fact, Reach, Record},
  fixtures::{Below, Counter, Item, LABEL, Outlet, Ticket, fingerprint},
  heartbeat::{Fenced, Reading},
  held::Held,
  intake::Intake,
  ledger::Stage,
  member::{
    Ask, BuildEnd, CallEnd, Caught, End, Ended, FinishEnd, Hands, Loop, Outbox, Shares, Stepped,
  },
  park::{self, MemberWaker},
  quarantine::Quarantine,
  requests::{Request, RequestDrive, ServiceCell},
  supervisor::MemberKind,
  ways::Ways,
  work::{Doors, Emit},
};

/// What a member's step reaches of the `Sim`.
pub(super) struct Ctx<'a> {
  pub(super) plan: &'a Plan,
  pub(super) gates: &'a BTreeSet<Gate>,
  pub(super) below: &'a Below<Out>,
  pub(super) trace_log: Option<&'a Arc<Mutex<TraceLog>>>,
  /// The facts channel.
  pub(super) facts: &'a mut VecDeque<Fact>,
  /// What the step tells the observer.
  pub(super) told: &'a mut Vec<Event>,
  /// The hooks that returned.
  pub(super) hooks: &'a mut usize,
  /// What each tail's `emit` answered, in order, with the member whose hook asked.
  pub(super) tail_replies: &'a mut Vec<(Member, Result<(), EmitError<Out>>)>,
  /// The items of each turn whose call returned `Recoverable`.
  pub(super) faulted: &'a mut BTreeSet<u64>,
  /// Replies of each item's `emit` doors, in order.
  pub(super) emit_replies: &'a mut BTreeMap<u64, Vec<Result<(), EmitError<Out>>>>,
  /// Replies of each item's `answer` doors, in order.
  pub(super) answer_replies: &'a mut BTreeMap<u64, Vec<Result<(), u64>>>,
  /// Replies of each item's `request` doors, in order.
  pub(super) request_replies: &'a mut BTreeMap<u64, Vec<super::SimRequestReply>>,
  /// Readings of `is_given_up` for each item, in order.
  pub(super) given_up_reads: &'a mut BTreeMap<u64, Vec<bool>>,
  /// Readings of `is_withdrawn` for each item, in order.
  pub(super) withdrawn_reads: &'a mut BTreeMap<u64, Vec<bool>>,
  /// Members that entered `prepare` for each item, in call order.
  pub(super) prepare_callers: &'a mut BTreeMap<u64, Vec<Member>>,
  /// What `advance` received (`Ok(id)` or `Err(fault)`) for each item.
  pub(super) advance_made: &'a mut BTreeMap<u64, Result<u64, &'static str>>,
}

/// Where a law can ask a member to stop: the step it makes next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum At {
  /// The lend of what a take brought.
  Lend,
  /// One action of the hands, before the call.
  Before,
  /// One action of the hands, after the call.
  After,
  /// The `Idle` write before reporting a loss.
  ReportWrite,
  /// Sealing and reporting a loss, after its `Idle` write.
  ReportSend,
  /// Spinning on a refused `emit` door.
  SpinEmit,
  /// Spinning on a refused `answer` door.
  SpinAnswer,
  /// Spinning on a refused undeclared `request` door.
  SpinRequestUndeclared,
}

/// What a member waits for, parked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
  /// Its first poll.
  Start,
  /// Its enlistment, work, or flush (driven by `Loop`).
  Machine,
  /// Room below, in a door.
  Door,
  /// A service's capacity or reply, in a request door.
  Request,
  /// A future of its body's own.
  Gate(Gate),
}

/// What the runner is executing beside [`Loop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Script {
  /// Step [`Loop`] next.
  Machine,
  /// End the current poll and park (or drop a cancelled task).
  Leave,
  /// Run the scripted build (`Ask::Build`).
  Build,
  BuildStall(Gate),
  /// Run the next scripted act inside a call (`Ask::Call`).
  Act,
  ActStall(Gate),
  AwaitCheck(Gate),
  /// Run one step of the open `emit` door (`Doors::emit_step`).
  DoorStep,
  /// Run one step of the open `request` door (`Doors::request_step`).
  RequestStep,
  /// Spin on `emit` for the current item, one try per step.
  SpinEmit,
  /// Spin on `answer` for the current item, one try per step.
  SpinAnswer,
  /// Spin on an undeclared `request` for the current item, one try per step.
  SpinRequestUndeclared,
  /// Run the scripted `finish` (`Ask::Finish`).
  Hook,
  HookStall(Gate),
  /// Run one step of the tail's open `emit` door.
  HookStep,
  /// Drop the body's state (`Ask::DropState`).
  DropState,
  DropStall(Gate),
  /// A closed stream's state drop at `Phase::Boundary` stalled on a gate.
  StreamDropStall(Gate),
  /// The generation has ended.
  Ended,
}

/// One open request door held across steps in the simulator.
enum OpenRequest {
  Declared(Request<SimSvc>),
  Undeclared(Request<UndeclaredSvc>),
}

impl OpenRequest {
  fn as_drive_mut(&mut self) -> &mut dyn RequestDrive {
    match self {
      Self::Declared(request) => request,
      Self::Undeclared(request) => request,
    }
  }

  const fn is_at_act(&self) -> bool {
    match self {
      Self::Declared(request) => request.is_at_act(),
      Self::Undeclared(request) => request.is_at_act(),
    }
  }

  #[expect(
    clippy::result_large_err,
    reason = "test simulator returns RequestError directly"
  )]
  fn take_answer(mut self) -> super::SimRequestReply {
    match &mut self {
      Self::Declared(request) => request.take_answer(),
      Self::Undeclared(request) => request.take_answer(),
    }
  }
}

/// The call in hand: its stage, its items, what its `prepare` made (for `advance`), and where the
/// script stands in them.
struct Call<M> {
  stage: Stage,
  /// For `Stage::Prepare`: whether this is the item's second `prepare` call.
  second: bool,
  /// For `Stage::Advance`: what `prepare` made, held until the call ends.
  _made: Option<M>,
  items: Vec<Item>,
  at: usize,
  act: usize,
  /// The outputs made for the item at `at`.
  emits: u64,
  forget: bool,
  /// The door that is open, where one is.
  door: Option<Emit<Out>>,
  /// The request door that is open, where one is.
  request: Option<OpenRequest>,
  /// Whether that door stays open past its poll.
  keeps: bool,
  /// Whether completing the current door loops back into `Script::SpinEmit`.
  spin_emit: bool,
  /// Whether completing the current request loops back into `Script::SpinRequestUndeclared`.
  spin_request: bool,
}

impl<M> Call<M> {
  fn work(items: Vec<Item>) -> Self {
    Self {
      stage: Stage::Work,
      second: false,
      _made: None,
      items,
      at: 0,
      act: 0,
      emits: 0,
      forget: false,
      door: None,
      request: None,
      keeps: false,
      spin_emit: false,
      spin_request: false,
    }
  }

  fn prepare(items: Vec<Item>, second: bool) -> Self {
    Self {
      stage: Stage::Prepare,
      second,
      _made: None,
      items,
      at: 0,
      act: 0,
      emits: 0,
      forget: false,
      door: None,
      request: None,
      keeps: false,
      spin_emit: false,
      spin_request: false,
    }
  }

  fn advance(items: Vec<Item>, made: M) -> Self {
    Self {
      stage: Stage::Advance,
      second: false,
      _made: Some(made),
      items,
      at: 0,
      act: 0,
      emits: 0,
      forget: false,
      door: None,
      request: None,
      keeps: false,
      spin_emit: false,
      spin_request: false,
    }
  }
}

/// A state whose drop panics, once, where no unwind runs.
struct Brittle;

impl Drop for Brittle {
  fn drop(&mut self) {
    if !std::thread::panicking() {
      panic!("a state's drop that panics");
    }
  }
}

/// One generation of one member.
pub(super) struct Gen<F: Field = PoolField> {
  pub(super) member: Member,
  kind: MemberKind,
  pub(super) reach: Reach<<F::Way as Ways>::Cells, Ticket, Outlet<Out>>,
  waker: Waker,
  wakes: Arc<Counter>,
  counting_waker: Waker,
  machine: Loop<<F::Way as Ways>::Intake, Outlet<Out>, Out>,
  /// Whether the driver closed its cells.
  pub(super) closed: bool,
  pub(super) enlisted: bool,
  /// Whether its body's state stands.
  has_state: bool,
  script: Script,
  parked: bool,
  wait: Wait,
  resume: Script,
  /// Whether a resumed task poll inside a call must first run [`park::begin_call_poll`].
  task_write: bool,
  call: Option<Call<<<F::Way as Ways>::Intake as Intake>::Made>>,
  /// The door of the hook in hand's tail, where it is open.
  tail: Option<Emit<Out>>,
  /// Whether its hook returned, and the machine's step that follows was not made yet.
  hook_returned: bool,
  pub(super) frozen: bool,
  pub(super) freeze_asked: bool,
  pub(super) held: bool,
  pub(super) cancelled: bool,
  pub(super) ended: bool,
  /// When its freeze took effect.
  pub(super) frozen_at: Option<Moment>,
  /// Where its silence begins: its freeze, or the first wake that reached it since.
  pub(super) silence_from: Option<Moment>,
  /// Its count of wakes when it was frozen.
  wakes_at_freeze: usize,
  /// Whether its claims were read settled, once its silence had lasted long enough.
  pub(super) cleared: bool,
}

impl Gen<PoolField> {
  pub(super) fn receiver(&self) -> &SimReceiver {
    self.reach.cells()
  }
}

impl<F: Field> Gen<F> {
  /// A generation that was just spawned, over its real [`Reach`] and [`Loop`].
  #[allow(
    clippy::too_many_arguments,
    reason = "shares all handles of one team generation into its machine"
  )]
  pub(super) fn new(
    member: Member,
    kind: MemberKind,
    way: &F::Way,
    flusher: Waker,
    quarantine: &Arc<Quarantine>,
    late: &Arc<LateMarks<u64>>,
    lends: &Arc<LateLends<Ticket>>,
    record: &Arc<Record>,
    services: &Arc<ServiceCell>,
  ) -> Self {
    let member_waker = MemberWaker::task();
    let (wakes, counting_waker) = Counter::waker();
    let reach = Reach::new(
      member,
      std::sync::Arc::clone(&member_waker),
      Arc::new(way.cells()),
    );
    let _ = reach.waker().attend(&counting_waker);
    let waker = Waker::from(std::sync::Arc::clone(reach.waker()));
    let shares = Shares {
      claims: Arc::clone(reach.claims()),
      downstream: Arc::clone(reach.downstream()),
      request: Arc::clone(reach.request()),
      services: Arc::clone(services),
      quarantine: Arc::clone(quarantine),
      suspects: way.suspects(),
      flusher,
      late: Arc::clone(late),
      lends: Arc::clone(lends),
      record: Arc::clone(record),
      fingerprint,
    };
    let hands: Hands<Item, Ticket, Outlet<Out>, Out> =
      Hands::new(member, Utf8Bytes::from_static(LABEL), shares);
    let machine: Loop<<F::Way as Ways>::Intake, Outlet<Out>, Out> = Loop::new(
      member,
      kind,
      Arc::clone(reach.words()),
      waker.clone(),
      way.seed(reach.cells(), member),
      hands,
    );
    Self {
      member,
      kind,
      reach,
      waker,
      wakes,
      counting_waker,
      machine,
      closed: false,
      enlisted: false,
      has_state: false,
      script: Script::Ended,
      parked: true,
      wait: Wait::Start,
      resume: Script::Machine,
      task_write: false,
      call: None,
      tail: None,
      hook_returned: false,
      frozen: false,
      freeze_asked: false,
      held: false,
      cancelled: false,
      ended: false,
      frozen_at: None,
      silence_from: None,
      wakes_at_freeze: 0,
      cleared: false,
    }
  }

  pub(super) fn claims(&self) -> &Claims<Ticket> {
    self.reach.claims()
  }

  pub(super) fn downstream(&self) -> &DownstreamCell<Outlet<Out>, u64> {
    self.reach.downstream()
  }

  pub(super) const fn intake(&self) -> &<F::Way as Ways>::Intake {
    self.machine.intake()
  }

  pub(super) fn after_handed(&self) -> usize {
    self.machine.after_handed()
  }

  pub(super) fn heartbeat(&self) -> Reading {
    self.reach.heartbeat().read()
  }

  pub(super) const fn turns(&self) -> u64 {
    self.machine.turns()
  }

  /// Its freeze takes effect at `now`. Its silence begins then where it stands under `Working`,
  /// inside a poll, or woken; otherwise at the first wake that reaches it.
  pub(super) fn freeze_now(&mut self, now: Moment) {
    self.frozen = true;
    self.frozen_at = Some(now);
    let run = self.reach.waker().run().read();
    if matches!(self.reach.heartbeat().read().activity, Activity::Working)
      || run.in_poll
      || run.woken
    {
      self.silence_from = Some(now);
    } else {
      self.wakes_at_freeze = self.wakes.wakes();
    }
  }

  /// A wake that reached it since its freeze begins its silence, at `now`.
  pub(super) fn note_wake(&mut self, now: Moment) {
    if self.frozen && self.silence_from.is_none() && self.wakes.wakes() > self.wakes_at_freeze {
      self.silence_from = Some(now);
    }
  }

  /// Whether it is parked in its wait for work.
  pub(super) const fn waits_for_work(&self) -> bool {
    self.parked && matches!(self.wait, Wait::Machine) && self.machine.is_waiting_for_work()
  }

  /// Whether it can make a step: it is inside a poll, or it is parked and woken; and it is
  /// neither frozen, nor held, nor ended, nor a task that was cancelled while it was parked.
  pub(super) fn can_move(&self, gates: &BTreeSet<Gate>) -> bool {
    if self.ended || self.frozen || self.held {
      return false;
    }
    if self.parked {
      return !self.cancelled && self.reach.waker().run().is_woken();
    }
    if self.task_write {
      return true;
    }
    match self.script {
      Script::BuildStall(gate)
      | Script::ActStall(gate)
      | Script::DropStall(gate)
      | Script::StreamDropStall(gate)
      | Script::HookStall(gate) => gates.contains(&gate),
      _ => true,
    }
  }

  /// Whether it stands where it can be frozen: parked, or before a step that calls into code that
  /// is not the crate's.
  pub(super) const fn at_a_stop(&self) -> bool {
    if self.parked {
      return true;
    }
    if self.task_write {
      return false;
    }
    match self.script {
      Script::Machine => self.machine.at_a_stop(),
      Script::Build
      | Script::BuildStall(_)
      | Script::Act
      | Script::ActStall(_)
      | Script::AwaitCheck(_)
      | Script::SpinEmit
      | Script::SpinAnswer
      | Script::SpinRequestUndeclared
      | Script::Hook
      | Script::HookStall(_)
      | Script::DropState
      | Script::DropStall(_)
      | Script::StreamDropStall(_) => true,
      Script::HookStep => match &self.tail {
        Some(emit) => emit.is_at_poll(),
        None => false,
      },
      Script::DoorStep => match &self.call {
        Some(call) => match &call.door {
          Some(emit) => emit.is_at_poll(),
          None => false,
        },
        None => false,
      },
      Script::RequestStep => match &self.call {
        Some(call) => match &call.request {
          Some(request) => request.is_at_act(),
          None => false,
        },
        None => false,
      },
      Script::Leave | Script::Ended => false,
    }
  }

  /// Whether its next step is `at`.
  pub(super) const fn is_at(&self, at: At) -> bool {
    if self.parked || self.task_write {
      return false;
    }
    match at {
      At::Lend => matches!(self.script, Script::Machine) && self.machine.is_at_lend(),
      At::Before => matches!(self.script, Script::Machine) && self.machine.is_at_before(),
      At::After => matches!(self.script, Script::Machine) && self.machine.is_at_after(),
      At::ReportWrite => {
        matches!(self.script, Script::Machine) && self.machine.is_at_report_write()
      }
      At::ReportSend => matches!(self.script, Script::Machine) && self.machine.is_at_report_send(),
      At::SpinEmit => matches!(self.script, Script::SpinEmit),
      At::SpinAnswer => matches!(self.script, Script::SpinAnswer),
      At::SpinRequestUndeclared => matches!(self.script, Script::SpinRequestUndeclared),
    }
  }

  /// Whether it is parked.
  pub(super) const fn is_parked(&self) -> bool {
    self.parked
  }

  /// Whether its woken mark is set, outside a poll.
  pub(super) fn is_woken(&self) -> bool {
    let run = self.reach.waker().run().read();
    run.woken && !run.in_poll
  }

  /// Whether it is parked on `gate`.
  pub(super) fn awaits(&self, gate: Gate) -> bool {
    self.parked && self.wait == Wait::Gate(gate)
  }

  /// Wakes it.
  pub(super) fn wake(&self) {
    self.waker.wake_by_ref();
  }

  /// The tickets a take brought it, and that it did not lend yet.
  pub(super) fn taken(&self) -> usize {
    F::taken(self.machine.intake())
  }

  /// Item ids of any `Prepared` values still held on this generation's stack (`call` or `intake`).
  pub(super) fn held_prepared_ids(&self) -> Vec<u64> {
    let mut ids = Vec::new();
    if let Some(call) = &self.call
      && let Some(made) = &call._made
      && let Some(id) = F::prepared_id_of(made)
    {
      ids.push(id);
    }
    if let Some(id) = F::intake_prepared_id(self.machine.intake()) {
      ids.push(id);
    }
    ids
  }

  /// One step.
  pub(super) fn step(&mut self, field: &mut F, ctx: &mut Ctx<'_>) {
    if self.parked {
      // A poll begins: woken, it re-attends its counting waker and runs again.
      self.parked = false;
      let _ = self.reach.waker().attend(&self.counting_waker);
      self.reach.waker().run().enter();
      let kept = self.machine.beat().reading();
      if self.kind == MemberKind::Task
        && (self.call.is_some() || self.tail.is_some())
        && kept.call
        && kept.activity != Activity::Working
      {
        self.task_write = true;
      }
      self.script = mem::replace(&mut self.resume, Script::Ended);
      return;
    }
    if mem::take(&mut self.task_write) {
      if park::begin_call_poll(self.reach.heartbeat(), self.machine.beat()).is_err() {
        if self.tail.take().is_some() {
          self.machine.finish_ended(FinishEnd::Fenced);
        } else {
          self.call = None;
          self.machine.called(CallEnd::Fenced);
        }
        self.script = Script::Machine;
      }
      return;
    }
    let script = mem::replace(&mut self.script, Script::Ended);
    self.script = match script {
      Script::Machine => self.step_machine(field, ctx),
      Script::Leave => {
        if self.clean_up(ctx).is_err() {
          self.call = None;
          self.machine.called(CallEnd::Fenced);
          self.script = Script::Machine;
          return;
        }
        self.reach.waker().run().leave();
        if self.cancelled {
          // A cancelled task's future is dropped at the end of its poll.
          self.drop_task(ctx);
        } else {
          self.parked = true;
        }
        Script::Ended
      }
      Script::Build => match ctx.plan.build_of(self.member) {
        BuildAct::Builds => {
          self.has_state = true;
          self.machine.built(BuildEnd::Built);
          Script::Machine
        }
        BuildAct::Later => {
          self
            .machine
            .built(BuildEnd::Unbuilt(Unbuilt::Later(Utf8Bytes::from_static(
              UNBUILT,
            ))));
          Script::Machine
        }
        BuildAct::Never => {
          self
            .machine
            .built(BuildEnd::Unbuilt(Unbuilt::Never(Utf8Bytes::from_static(
              UNBUILT,
            ))));
          Script::Machine
        }
        BuildAct::Panic => {
          self
            .machine
            .built(BuildEnd::Panicked(Utf8Bytes::from_static(UNBUILT)));
          Script::Machine
        }
        BuildAct::Die => {
          let mut out = Outbox::default();
          let _trace_guard = F::enter_step_ctx(
            self.member,
            self.machine.intake(),
            self.machine.first_item(),
            ctx,
          );
          self.machine.let_go(&mut out);
          drop(_trace_guard);
          forward_outbox(out, ctx);
          ctx.facts.push_back(Fact::Crashed(self.member));
          self.ended = true;
          Script::Ended
        }
        BuildAct::Stall(gate) => Script::BuildStall(gate),
        BuildAct::NoThread => unreachable!("a build that has no thread is never spawned"),
      },
      Script::BuildStall(_) => {
        self.has_state = true;
        self.machine.built(BuildEnd::Built);
        Script::Machine
      }
      Script::Act => self.act(field, ctx),
      Script::ActStall(_) => Script::Act,
      Script::AwaitCheck(gate) => {
        if ctx.gates.contains(&gate) {
          Script::Act
        } else {
          self.park(Wait::Gate(gate), Script::AwaitCheck(gate))
        }
      }
      Script::DoorStep => self.door_step(ctx),
      Script::RequestStep => self.request_step(ctx),
      Script::SpinEmit => self.spin_emit_step(ctx),
      Script::SpinAnswer => self.spin_answer_step(ctx),
      Script::SpinRequestUndeclared => self.spin_request_step(ctx),
      Script::Hook => match ctx.plan.hook_of(self.member.index()) {
        HookAct::Returns => self.hook_returns(),
        HookAct::Stall(gate) => Script::HookStall(gate),
        HookAct::Emits(output) => {
          self.tail = Some(Emit::new(0, output));
          Script::HookStep
        }
        HookAct::Panics => {
          let payload = Held::new(Box::new(PANIC) as Box<dyn Any + Send>);
          self.machine.finish_ended(FinishEnd::Panicked(payload));
          Script::Machine
        }
      },
      Script::HookStall(_) => self.hook_returns(),
      Script::HookStep => self.hook_step(ctx),
      Script::DropState => {
        let act = ctx.plan.drop_of(self.member);
        if !self.machine.is_letting_go()
          && let DropAct::Stall(gate) = act
        {
          Script::DropStall(gate)
        } else {
          let act = if matches!(act, DropAct::Panic) {
            DropAct::Panic
          } else {
            DropAct::Returns
          };
          self.drop_state(act, ctx);
          self.machine.state_dropped();
          Script::Machine
        }
      }
      Script::DropStall(_) => {
        self.has_state = false;
        self.machine.state_dropped();
        Script::Machine
      }
      Script::StreamDropStall(_) => self.step_machine_now(field, ctx),
      Script::Ended => Script::Ended,
    };
  }

  /// Steps [`Loop`] once, stalling before `Phase::Boundary` if a closed stream's state drop is
  /// scripted to stall on an unopened gate.
  fn step_machine(&mut self, field: &mut F, ctx: &mut Ctx<'_>) -> Script {
    if self.machine.is_at_boundary()
      && let Some(gate) = F::stream_drop_stall(self.machine.intake(), ctx)
      && !ctx.gates.contains(&gate)
    {
      return Script::StreamDropStall(gate);
    }
    self.step_machine_now(field, ctx)
  }

  /// Steps [`Loop`] once and maps its [`Ask`] to the runner's next script state.
  fn step_machine_now(&mut self, field: &mut F, ctx: &mut Ctx<'_>) -> Script {
    let mut out = Outbox::default();
    let returned = mem::take(&mut self.hook_returned);
    let _trace_guard = F::enter_step_ctx(
      self.member,
      self.machine.intake(),
      self.machine.first_item(),
      ctx,
    );
    let ask = self.machine.step(&mut out);
    drop(_trace_guard);
    forward_outbox(out, ctx);
    if returned && !self.reach.heartbeat().is_fenced() {
      // The step behind a hook's return wrote the heartbeat, and did not meet the fence.
      *ctx.hooks += 1;
    }
    match ask {
      Ask::Go | Ask::Yield => Script::Machine,
      Ask::Park => self.park(Wait::Machine, Script::Machine),
      Ask::Build => Script::Build,
      Ask::Call => {
        let mut lent = self.machine.lend().expect("a call lends its turn's items");
        let (call, _) = lent.call().expect("a call lends its turn");
        let items = call.items.to_vec();
        match call.given {
          Given::Prepare => {
            assert_eq!(items.len(), 1, "a prepare turn lends one item");
            let callers = ctx.prepare_callers.entry(items[0].id).or_default();
            let second = !callers.is_empty();
            callers.push(self.member);
            self.call = Some(Call::prepare(items, second));
          }
          Given::Advance(stream, made) => {
            if let Some(note) = field.on_advance_made(items[0].id, &made) {
              ctx.advance_made.insert(items[0].id, note);
            }
            F::record_call(self.member, stream, &items, call.last, ctx);
            self.call = Some(Call::advance(items, made));
          }
          Given::Work(stream) => {
            F::record_call(self.member, stream, &items, call.last, ctx);
            self.call = Some(Call::work(items));
          }
        }
        Script::Act
      }
      Ask::Finish => Script::Hook,
      Ask::DropState => Script::DropState,
      Ask::End(end) => {
        match end {
          End::Stated(fact) => ctx.facts.push_back(fact),
          End::Crash => ctx.facts.push_back(Fact::Crashed(self.member)),
          End::Quiet => {}
        }
        self.ended = true;
        Script::Ended
      }
    }
  }

  /// A task that was cancelled while it was parked, or at the end of its poll: what its frame
  /// held is let go, and its last fact is sent.
  pub(super) fn drop_task(&mut self, ctx: &mut Ctx<'_>) {
    self.parked = false;
    self.task_write = false;
    self.call = None;
    self.tail = None;
    let mut out = Outbox::default();
    let _trace_guard = F::enter_step_ctx(
      self.member,
      self.machine.intake(),
      self.machine.first_item(),
      ctx,
    );
    let end = self.machine.cancel_task(&mut out);
    drop(_trace_guard);
    forward_outbox(out, ctx);
    if self.has_state {
      let act = match ctx.plan.drop_of(self.member) {
        DropAct::Panic => DropAct::Panic,
        DropAct::Returns | DropAct::Stall(_) => DropAct::Returns,
      };
      self.drop_state(act, ctx);
    }
    match end {
      End::Stated(fact) => ctx.facts.push_back(fact),
      End::Crash => ctx.facts.push_back(Fact::Crashed(self.member)),
      End::Quiet => {}
    }
    self.ended = true;
    self.script = Script::Ended;
  }

  /// What the wrapper of a task's call does after a poll of the body: the member's own cleanup of
  /// the doors that the body let go of. Where it let go of none, that writes nothing.
  fn clean_up(&mut self, ctx: &mut Ctx<'_>) -> Result<(), Fenced> {
    if self.kind != MemberKind::Task || self.call.is_none() {
      return Ok(());
    }
    let mut caught = Vec::new();
    let cleaned = {
      let lent = self
        .machine
        .lend()
        .expect("a call that goes on lends its doors");
      lent.cleanup().run(|item| caught.push(item))
    };
    tell_caught(ctx, caught);
    cleaned
  }

  /// Parks on `wait` at the end of this poll; woken, it goes on at `resume`.
  fn park(&mut self, wait: Wait, resume: Script) -> Script {
    self.wait = wait;
    self.resume = resume;
    Script::Leave
  }

  /// One act of the body's script; or, once an item's acts are done, its answer (or its made value
  /// for a `prepare`).
  fn act(&mut self, field: &mut F, ctx: &mut Ctx<'_>) -> Script {
    let plan = ctx.plan;
    let call = self.call.as_mut().expect("an act comes in a call");
    let at = call.at;
    let item = call.items[at];
    if call.stage == Stage::Prepare {
      let second = call.second;
      let Some(&act) = plan.prepare_acts_of(item.id, second).get(call.act) else {
        self.call = None;
        let made = field
          .made(&item, Ok(()))
          .expect("a pipelined field makes a value for prepare");
        self.machine.called(CallEnd::Made(made));
        return Script::Machine;
      };
      call.act += 1;
      return match act {
        Act::Stall(gate) => {
          if ctx.gates.contains(&gate) {
            Script::Act
          } else {
            Script::ActStall(gate)
          }
        }
        Act::Await(gate) => {
          if ctx.gates.contains(&gate) {
            Script::Act
          } else if self.kind == MemberKind::Task {
            self.park(Wait::Gate(gate), Script::AwaitCheck(gate))
          } else {
            Script::ActStall(gate)
          }
        }
        Act::Panic => {
          self.call = None;
          self
            .machine
            .called(CallEnd::Ended(Ended::panicked(Box::new(PANIC))));
          Script::Machine
        }
        Act::Lose => {
          self.call = None;
          self
            .machine
            .called(CallEnd::Ended(Ended::returned(Err(Fault::Fatal(LOSE)))));
          Script::Machine
        }
        Act::Fail => {
          self.call = None;
          let made = field
            .made(&item, Err(FAIL))
            .expect("a pipelined field makes a fault for prepare");
          self.machine.called(CallEnd::Made(made));
          Script::Machine
        }
        other => unreachable!("prepare_acts rejected `{other:?}` when the plan was made"),
      };
    }
    let Some(&act) = plan.acts_of(item.id).get(call.act) else {
      // The item's acts are done: read `is_given_up` and answer with its id unless forgotten.
      let forget = call.forget;
      let (given_up, answer_reply) = {
        let mut lent = self
          .machine
          .lend()
          .expect("a body answers through its doors");
        let doors = lent.doors();
        let given_up = Doors::<Out, u64>::is_given_up(doors, at);
        let answer_reply = if forget {
          None
        } else {
          Some(Doors::<Out, u64>::answer(doors, at, item.id).map_err(AlreadySettled::into_inner))
        };
        (given_up, answer_reply)
      };
      self.drain_machine(ctx);
      ctx
        .given_up_reads
        .entry(item.id)
        .or_default()
        .push(given_up);
      if let Some(reply) = answer_reply {
        ctx.answer_replies.entry(item.id).or_default().push(reply);
      }
      let call = self.call.as_mut().expect("call stands");
      call.at += 1;
      call.act = 0;
      call.emits = 0;
      call.forget = false;
      if call.at < call.items.len() {
        return Script::Act;
      }
      let ended = if self.clean_up(ctx).is_ok() {
        CallEnd::Ended(Ended::returned(Ok(())))
      } else {
        CallEnd::Fenced
      };
      self.call = None;
      self.machine.called(ended);
      return Script::Machine;
    };
    call.act += 1;
    match act {
      Act::Emit | Act::PollEmit => {
        call.door = Some(Emit::new(at, (item.id, call.emits)));
        call.emits += 1;
        call.keeps = act == Act::PollEmit;
        call.spin_emit = false;
        Script::DoorStep
      }
      Act::LetGo => {
        let emit = call
          .door
          .take()
          .expect("a body lets go of a door that it left open");
        {
          let mut lent = self
            .machine
            .lend()
            .expect("a body lets go of its turn's doors");
          Doors::<Out, u64>::door_dropped(lent.doors());
        }
        drop(emit);
        self.drain_machine(ctx);
        Script::Act
      }
      Act::Await(gate) => {
        if ctx.gates.contains(&gate) {
          Script::Act
        } else if self.kind == MemberKind::Task {
          self.park(Wait::Gate(gate), Script::AwaitCheck(gate))
        } else {
          Script::ActStall(gate)
        }
      }
      Act::Withdrawn => {
        let withdrawn = {
          let mut lent = self.machine.lend().expect("a body reads through its doors");
          Doors::<Out, u64>::is_withdrawn(lent.doors(), at)
        };
        self.drain_machine(ctx);
        ctx
          .withdrawn_reads
          .entry(item.id)
          .or_default()
          .push(withdrawn);
        Script::Act
      }
      Act::Forget => {
        call.forget = true;
        Script::Act
      }
      Act::Panic => {
        self.call = None;
        self
          .machine
          .called(CallEnd::Ended(Ended::panicked(Box::new(PANIC))));
        Script::Machine
      }
      Act::Lose => {
        self.call = None;
        self
          .machine
          .called(CallEnd::Ended(Ended::returned(Err(Fault::Fatal(LOSE)))));
        Script::Machine
      }
      Act::Fail => {
        let items: Vec<u64> = call.items.iter().map(|item| item.id).collect();
        ctx.faulted.extend(items);
        self.call = None;
        self
          .machine
          .called(CallEnd::Ended(Ended::returned(Err(Fault::Recoverable(
            FAIL,
          )))));
        Script::Machine
      }
      Act::Stall(gate) => {
        if ctx.gates.contains(&gate) {
          Script::Act
        } else {
          Script::ActStall(gate)
        }
      }
      Act::SpinEmit => {
        call.spin_emit = true;
        Script::SpinEmit
      }
      Act::SpinAnswer => {
        let reply = {
          let mut lent = self
            .machine
            .lend()
            .expect("a body answers through its doors");
          Doors::<Out, u64>::answer(lent.doors(), at, item.id).map_err(AlreadySettled::into_inner)
        };
        self.drain_machine(ctx);
        ctx.answer_replies.entry(item.id).or_default().push(reply);
        Script::SpinAnswer
      }
      Act::PanicNextReady => {
        ctx.below.panic_next_ready();
        Script::Act
      }
      Act::PanicNextSend => {
        ctx.below.panic_next_send();
        Script::Act
      }
      Act::PanicNextClone => {
        ctx.below.panic_next_clone();
        Script::Act
      }
      Act::Request => {
        call.request = Some(OpenRequest::Declared(Request::new(
          Priority::Batch,
          item.id,
        )));
        call.spin_request = false;
        Script::RequestStep
      }
      Act::RequestUndeclared => {
        call.request = Some(OpenRequest::Undeclared(Request::new(
          Priority::Batch,
          item.id,
        )));
        call.spin_request = false;
        Script::RequestStep
      }
      Act::SpinRequestUndeclared => {
        call.spin_request = true;
        Script::SpinRequestUndeclared
      }
      Act::GiveUpStream => {
        {
          let mut lent = self
            .machine
            .lend()
            .expect("a body gives up its stream through its doors");
          Doors::<Out, u64>::give_up_stream(lent.doors());
        }
        self.drain_machine(ctx);
        Script::Act
      }
      Act::AnswerNow => {
        let reply = {
          let mut lent = self
            .machine
            .lend()
            .expect("a body answers through its doors");
          Doors::<Out, u64>::answer(lent.doors(), at, item.id).map_err(AlreadySettled::into_inner)
        };
        self.drain_machine(ctx);
        ctx.answer_replies.entry(item.id).or_default().push(reply);
        if let Some(call) = self.call.as_mut() {
          call.forget = true;
        }
        Script::Act
      }
    }
  }

  /// Its hook returns.
  fn hook_returns(&mut self) -> Script {
    self.hook_returned = true;
    self.machine.finish_ended(FinishEnd::Returned);
    Script::Machine
  }

  /// One step of the open door of its hook's tail.
  fn hook_step(&mut self, ctx: &mut Ctx<'_>) -> Script {
    let mut emit = self.tail.take().expect("a hook's step has its emit");
    let mut cx = Context::from_waker(&self.waker);
    let stepped = {
      let mut lent = self
        .machine
        .lend_tail()
        .expect("a hook emits through its doors");
      let (_, doors) = lent.split();
      Doors::<Out, u64>::emit_step(doors, &mut cx, &mut emit)
    };
    self.drain_machine(ctx);
    match stepped {
      Stepped::Go => {
        self.tail = Some(emit);
        Script::HookStep
      }
      Stepped::Done(reply) => {
        ctx.tail_replies.push((self.member, reply));
        self.hook_returns()
      }
      Stepped::Park => {
        self.tail = Some(emit);
        self.park(Wait::Door, Script::HookStep)
      }
    }
  }

  /// One step of the open door through [`Doors::emit_step`].
  fn door_step(&mut self, ctx: &mut Ctx<'_>) -> Script {
    let (item_id, keeps, spin_emit, mut emit) = {
      let call = self.call.as_mut().expect("a door is polled in a call");
      let item_id = call.items[call.at].id;
      let emit = call.door.take().expect("a door step has its emit");
      (item_id, call.keeps, call.spin_emit, emit)
    };
    let mut cx = Context::from_waker(&self.waker);
    let stepped = {
      let mut lent = self.machine.lend().expect("a body emits through its doors");
      Doors::<Out, u64>::emit_step(lent.doors(), &mut cx, &mut emit)
    };
    self.drain_machine(ctx);
    match stepped {
      Stepped::Go => {
        self.call.as_mut().expect("call stands").door = Some(emit);
        Script::DoorStep
      }
      Stepped::Done(reply) => {
        ctx.emit_replies.entry(item_id).or_default().push(reply);
        if spin_emit {
          Script::SpinEmit
        } else {
          Script::Act
        }
      }
      Stepped::Park if keeps => {
        self.call.as_mut().expect("call stands").door = Some(emit);
        Script::Act
      }
      Stepped::Park => {
        self.call.as_mut().expect("call stands").door = Some(emit);
        self.park(Wait::Door, Script::DoorStep)
      }
    }
  }

  /// One step of the open request door through [`Doors::request_step`].
  fn request_step(&mut self, ctx: &mut Ctx<'_>) -> Script {
    let (item_id, spin_request, mut request) = {
      let call = self.call.as_mut().expect("a request is polled in a call");
      let item_id = call.items[call.at].id;
      let request = call.request.take().expect("a request step has its request");
      (item_id, call.spin_request, request)
    };
    let mut cx = Context::from_waker(&self.waker);
    let stepped = {
      let mut lent = self
        .machine
        .lend()
        .expect("a body requests through its doors");
      Doors::<Out, u64>::request_step(lent.doors(), &mut cx, request.as_drive_mut())
    };
    self.drain_machine(ctx);
    match stepped {
      Stepped::Go => {
        self.call.as_mut().expect("call stands").request = Some(request);
        Script::RequestStep
      }
      Stepped::Done(()) => {
        let reply = request.take_answer();
        ctx.request_replies.entry(item_id).or_default().push(reply);
        if spin_request {
          Script::SpinRequestUndeclared
        } else {
          Script::Act
        }
      }
      Stepped::Park => {
        self.call.as_mut().expect("call stands").request = Some(request);
        self.park(Wait::Request, Script::RequestStep)
      }
    }
  }

  /// Starts a fresh undeclared `request` try on the current item and runs its first `request_step`.
  fn spin_request_step(&mut self, ctx: &mut Ctx<'_>) -> Script {
    let call = self.call.as_mut().expect("spin request runs in a call");
    let item_id = call.items[call.at].id;
    call.request = Some(OpenRequest::Undeclared(Request::new(
      Priority::Batch,
      item_id,
    )));
    call.spin_request = true;
    self.request_step(ctx)
  }

  /// Starts a fresh `emit` try on the current item and runs its first `emit_step`.
  fn spin_emit_step(&mut self, ctx: &mut Ctx<'_>) -> Script {
    let call = self.call.as_mut().expect("spin emit runs in a call");
    let at = call.at;
    let item_id = call.items[at].id;
    call.door = Some(Emit::new(at, (item_id, call.emits)));
    call.emits += 1;
    call.keeps = false;
    call.spin_emit = true;
    self.door_step(ctx)
  }

  /// Runs one refused `answer` try on the current item and stays in `Script::SpinAnswer`.
  fn spin_answer_step(&mut self, ctx: &mut Ctx<'_>) -> Script {
    let (at, item_id) = {
      let call = self.call.as_ref().expect("spin answer runs in a call");
      (call.at, call.items[call.at].id)
    };
    let reply = {
      let mut lent = self
        .machine
        .lend()
        .expect("a body answers through its doors");
      Doors::<Out, u64>::answer(lent.doors(), at, item_id).map_err(AlreadySettled::into_inner)
    };
    self.drain_machine(ctx);
    ctx.answer_replies.entry(item_id).or_default().push(reply);
    Script::SpinAnswer
  }

  /// The state's drop, as its act says; a drop that panics is caught, and told as `Drop`.
  fn drop_state(&mut self, act: DropAct, ctx: &mut Ctx<'_>) {
    self.has_state = false;
    if act == DropAct::Panic {
      let mut caught = Vec::new();
      let_go(Brittle, CallbackKind::Drop, &mut caught);
      tell_caught(ctx, caught);
    }
  }

  /// Drains caught panics and defects accumulated in the machine's hands.
  fn drain_machine(&mut self, ctx: &mut Ctx<'_>) {
    let mut out = Outbox::default();
    self.machine.drain_caught(&mut out);
    forward_outbox(out, ctx);
  }
}

/// Forwards facts, caught panics, and defects from `out` into `ctx`.
fn forward_outbox(out: Outbox, ctx: &mut Ctx<'_>) {
  ctx.facts.extend(out.facts);
  tell_caught(ctx, out.caught);
  ctx.told.extend(out.defects.into_iter().map(Event::Defect));
}

/// Tells each caught panic, with the name of its call.
fn tell_caught(ctx: &mut Ctx<'_>, caught: Vec<Caught>) {
  ctx.told.extend(caught.into_iter().map(|caught| {
    let call = caught.call;
    Event::CallbackPanicked(CallbackPanic::caught(call, caught.into_payload()))
  }));
}
