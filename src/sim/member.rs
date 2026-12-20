//! One generation of one member: the steps of a member's loop, one at a time. A step's write of
//! the heartbeat is a step of its own, made before the call that follows it, and a write that
//! meets the fence's mark sends the member to let go of what it holds.

use core::{
  mem,
  task::{Context, Poll},
};
use std::{
  collections::{BTreeSet, VecDeque},
  panic::resume_unwind,
  sync::Arc,
  task::Waker,
};

use fairlane::{Moment, Quota};
use smol_bytes::Utf8Bytes;

use super::{
  Out, SimHands, SimReceiver,
  plan::{Act, BuildAct, DropAct, FAIL, Gate, HookAct, LOSE, PANIC, Plan, UNBUILT},
  stand::{Fenced, Heartbeat, MemberWaker, RunWord, StopSignal},
};
use crate::{
  Activity, CallbackKind, CallbackPanic, Defect, Event, Fault, Member, Priority, Stopping, Unbuilt,
  cell::{DownstreamCell, Looked, ReceiverCell, Took},
  claim::{Claims, let_go},
  driver::Fact,
  fixtures::{Edge, Item, Ticket},
  heartbeat::{Beat, Heartbeat as RealHeartbeat, Sample},
  ledger::Stage,
  member::{Caught, DoorState, Ended, Lent, Ran, Unsealed},
  pooled::{Band, Banded, Batch},
  stop::StopSignal as RealStopSignal,
  supervisor::MemberKind,
  sync::AtomicBool,
  team::Finished,
  work::{Doors, Emit},
};

/// What a `Defect` says where a member's quota admitted no lane.
const NO_LANE: &str = "a member's quota admitted no lane";

/// What a member's step reaches of the `Sim`.
pub(super) struct Ctx<'a> {
  pub(super) plan: &'a Plan,
  pub(super) gates: &'a BTreeSet<Gate>,
  pub(super) quota: &'a Quota<Band<Priority>>,
  /// The facts channel.
  pub(super) facts: &'a mut VecDeque<Fact>,
  /// What the step tells the observer.
  pub(super) told: &'a mut Vec<Event>,
  pub(super) finished: &'a Finished,
  /// The hooks that returned.
  pub(super) hooks: &'a mut usize,
  /// The items of each turn whose call returned `Recoverable`.
  pub(super) faulted: &'a mut BTreeSet<u64>,
}

/// Where a law can ask a member to stop: the step it makes next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum At {
  /// The lend of what a take brought.
  Lend,
  /// One action of the hands, before the call.
  Before,
}

/// What a member waits for, parked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
  /// Its first poll.
  Start,
  /// Its enlistment.
  Enlist,
  /// Work.
  Work,
  /// Room below, in a door.
  Door,
  /// The flush after a turn.
  Flush,
  /// A future of its body's own.
  Gate(Gate),
}

/// How a build ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Built {
  State,
  Later,
  Never,
  Panicked,
}

/// A member's next step.
#[derive(Debug)]
enum Step {
  /// The end of a poll: the member parks.
  Leave,
  /// A task's poll begins inside its call: `Working`, with the door bit as it finds it.
  TaskWrite,
  BuildBegin,
  BuildStall(Gate),
  BuildEnd(Built),
  BuildFact(Built),
  EnlistWrite,
  EnlistPoll,
  TakeWrite,
  TakePoll,
  Lend,
  WorkingWrite,
  Begin,
  Before,
  CallBegin,
  Act,
  ActStall(Gate),
  AwaitCheck(Gate),
  DoorWrite,
  DoorPoll,
  CallEnd,
  Conclude,
  After,
  DropState,
  DropStall(Gate),
  ReportWrite(Unsealed),
  ReportSend(Unsealed),
  FlushWrite,
  FlushPoll,
  EndWrite,
  Hook,
  HookStall(Gate),
  HookWrite,
  EndDrop,
  EndDropStall(Gate),
  EndIdle,
  ExitedFact,
  LetGo,
  LastFact,
  Ended,
}

/// The call in hand: its items, and where the script stands in them.
struct Call {
  items: Vec<Item>,
  at: usize,
  act: usize,
  /// The outputs made for the item at `at`.
  emits: u64,
  forget: bool,
  /// The door that is open, where one is.
  door: Option<Emit<Out>>,
  /// Whether that door stays open past its poll.
  keeps: bool,
  ended: Option<Ended<&'static str>>,
}

impl Call {
  fn new(items: Vec<Item>) -> Self {
    Self {
      items,
      at: 0,
      act: 0,
      emits: 0,
      forget: false,
      door: None,
      keeps: false,
      ended: None,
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
pub(super) struct Gen {
  pub(super) member: Member,
  kind: MemberKind,
  pub(super) claims: Arc<Claims<Ticket>>,
  pub(super) downstream: Arc<DownstreamCell<Edge<Out>, u64>>,
  pub(super) receiver: SimReceiver,
  /// Whether the driver closed its cells.
  pub(super) closed: bool,
  pub(super) enlisted: bool,
  pub(super) heartbeat: Heartbeat,
  run: Arc<RunWord>,
  waker: Waker,
  stop: StopSignal,
  hands: Option<SimHands>,
  /// Whether its body's state stands.
  state: bool,
  /// Whether its body was called for an item or more.
  called: bool,
  /// Whether it ends at its stop signal.
  aborting: bool,
  turns: u64,
  pub(super) batch: Batch<Item, Ticket, Priority>,
  next: Step,
  parked: bool,
  wait: Wait,
  resume: Step,
  call: Option<Call>,
  /// Whether the call in hand lost its state.
  lost: bool,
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
  wakes_at_freeze: u64,
  /// Whether its claims were read settled, once its silence had lasted long enough.
  pub(super) cleared: bool,
  /// Real door plumbing used until the `Sim` migrates to `member::Loop`.
  door_heartbeat: RealHeartbeat,
  door_beat: Beat,
  door_stop: RealStopSignal,
  door_closed: bool,
  door_vacated: AtomicBool,
  door_dropped: AtomicBool,
}

impl Gen {
  /// A generation that was just spawned, over its hands and its two cells of the hands' own.
  pub(super) fn new(
    member: Member,
    kind: MemberKind,
    hands: SimHands,
    claims: Arc<Claims<Ticket>>,
    downstream: Arc<DownstreamCell<Edge<Out>, u64>>,
  ) -> Self {
    let run = Arc::new(RunWord::default());
    let waker = MemberWaker::waker(&run);
    // A thread starts running, and a task is polled first.
    run.wake();
    Self {
      member,
      kind,
      claims,
      downstream,
      receiver: ReceiverCell::new(),
      closed: false,
      enlisted: false,
      heartbeat: Heartbeat::new(),
      stop: StopSignal::new(waker.clone()),
      run,
      waker,
      hands: Some(hands),
      state: false,
      called: false,
      aborting: false,
      turns: 0,
      batch: Vec::new(),
      next: Step::Ended,
      parked: true,
      wait: Wait::Start,
      resume: Step::BuildBegin,
      call: None,
      lost: false,
      frozen: false,
      freeze_asked: false,
      held: false,
      cancelled: false,
      ended: false,
      frozen_at: None,
      silence_from: None,
      wakes_at_freeze: 0,
      cleared: false,
      door_heartbeat: RealHeartbeat::new(),
      door_beat: Beat::new(),
      door_stop: RealStopSignal::new(Waker::noop().clone()),
      door_closed: false,
      door_vacated: AtomicBool::new(false),
      door_dropped: AtomicBool::new(false),
    }
  }

  /// Its freeze takes effect at `now`. Its silence begins then where it stands under `Working`,
  /// inside a poll, or woken; otherwise at the first wake that reaches it.
  pub(super) fn freeze_now(&mut self, now: Moment) {
    self.frozen = true;
    self.frozen_at = Some(now);
    let run = self.run.read();
    if matches!(self.heartbeat.read().activity, Activity::Working) || run.in_poll || run.woken {
      self.silence_from = Some(now);
    } else {
      self.wakes_at_freeze = self.run.wakes();
    }
  }

  /// A wake that reached it since its freeze begins its silence, at `now`.
  pub(super) fn note_wake(&mut self, now: Moment) {
    if self.frozen && self.silence_from.is_none() && self.run.wakes() > self.wakes_at_freeze {
      self.silence_from = Some(now);
    }
  }

  /// Whether it is parked in its wait for work.
  pub(super) const fn waits_for_work(&self) -> bool {
    self.parked && matches!(self.wait, Wait::Work)
  }

  /// Whether it can make a step: it is inside a poll, or it is parked and woken; and it is
  /// neither frozen, nor held, nor ended, nor a task that was cancelled while it was parked.
  pub(super) fn can_move(&self, gates: &BTreeSet<Gate>) -> bool {
    if self.ended || self.frozen || self.held {
      return false;
    }
    if self.parked {
      return !self.cancelled && self.run.read().woken;
    }
    match self.next {
      Step::BuildStall(gate)
      | Step::ActStall(gate)
      | Step::DropStall(gate)
      | Step::HookStall(gate)
      | Step::EndDropStall(gate) => gates.contains(&gate),
      _ => true,
    }
  }

  /// Whether it stands where it can be frozen: parked, or before a step that calls into code that
  /// is not the crate's.
  ///
  /// Every action of its hands counts, those that run only the crate's own lines among them, since
  /// the next action cannot be read from here. That adds no state to the places the law draws: at
  /// each action it stands inside a poll, with every claim it holds at rest in its claims, its
  /// clone at rest in its cell, no door open and no notice of the channel held, and with the word
  /// its last write left: as it stands before the actions beside it that call a caller's code.
  pub(super) const fn at_a_stop(&self) -> bool {
    self.parked
      || matches!(
        self.next,
        Step::BuildBegin
          | Step::BuildStall(_)
          | Step::Begin
          | Step::Before
          | Step::Act
          | Step::ActStall(_)
          | Step::AwaitCheck(_)
          | Step::DoorPoll
          | Step::After
          | Step::DropState
          | Step::DropStall(_)
          | Step::FlushPoll
          | Step::Hook
          | Step::HookStall(_)
          | Step::EndDrop
          | Step::EndDropStall(_)
          | Step::LetGo
      )
  }

  /// Whether its next step is `at`.
  pub(super) const fn is_at(&self, at: At) -> bool {
    !self.parked
      && match at {
        At::Lend => matches!(self.next, Step::Lend),
        At::Before => matches!(self.next, Step::Before),
      }
  }

  /// Whether it is parked.
  pub(super) const fn is_parked(&self) -> bool {
    self.parked
  }

  /// Whether its woken mark is set, outside a poll.
  pub(super) fn is_woken(&self) -> bool {
    let run = self.run.read();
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

  /// Raises its stop signal.
  pub(super) fn raise_stop(&self) {
    self.stop.raise();
  }

  /// The tickets a take brought it, and that it did not lend yet.
  pub(super) fn taken(&self) -> usize {
    self
      .batch
      .iter()
      .filter(|received| !matches!(received.item(), Banded::Wake))
      .count()
  }

  /// What a sample reads of it.
  pub(super) fn sample(&self) -> Sample {
    Sample {
      member: self.member,
      heartbeat: self.heartbeat.read(),
      run: self.run.read(),
      parked: self.downstream.is_parked(),
      turns: self.turns,
      in_hand: self.claims.in_hand(),
    }
  }

  /// One step.
  pub(super) fn step(&mut self, ctx: &mut Ctx<'_>) {
    if self.parked {
      // A poll begins: woken, it runs again.
      self.parked = false;
      self.run.enter();
      let waits = matches!(
        self.heartbeat.read().activity,
        Activity::Idle | Activity::Emitting
      );
      if self.kind == MemberKind::Task && self.call.is_some() && waits {
        self.next = Step::TaskWrite;
      } else {
        self.next = mem::replace(&mut self.resume, Step::Ended);
      }
      return;
    }
    let step = mem::replace(&mut self.next, Step::Ended);
    self.next = match step {
      Step::Leave => {
        self.run.leave();
        if self.cancelled {
          // A cancelled task's future is dropped at the end of its poll.
          self.drop_task(ctx);
        } else {
          self.parked = true;
        }
        Step::Ended
      }
      Step::TaskWrite => {
        let door = self.heartbeat.read().door;
        let resume = mem::replace(&mut self.resume, Step::Ended);
        self.write(Activity::Working, Some(Stage::Work), true, door, resume)
      }
      Step::BuildBegin => match ctx.plan.build_of(self.member) {
        BuildAct::Builds => {
          self.state = true;
          Step::BuildEnd(Built::State)
        }
        BuildAct::Later => Step::BuildEnd(Built::Later),
        BuildAct::Never => Step::BuildEnd(Built::Never),
        BuildAct::Panic => Step::BuildEnd(Built::Panicked),
        BuildAct::Die => {
          ctx.facts.push_back(Fact::Crashed(self.member));
          self.end()
        }
        BuildAct::Stall(gate) => Step::BuildStall(gate),
        BuildAct::NoThread => unreachable!("a build that has no thread is never spawned"),
      },
      Step::BuildStall(_) => {
        self.state = true;
        Step::BuildEnd(Built::State)
      }
      Step::BuildEnd(built) => {
        self.write(Activity::Idle, None, false, false, Step::BuildFact(built))
      }
      Step::BuildFact(built) => self.built(built, ctx),
      Step::EnlistWrite => self.write(Activity::Idle, None, false, false, Step::EnlistPoll),
      Step::EnlistPoll => {
        // The look keeps the member's waker where the cell is empty: the fill wakes it.
        let mut caught = Vec::new();
        let looked = self.downstream.look(&self.waker, &mut caught);
        tell_caught(ctx, caught);
        let looked = match looked {
          Ok(looked) => looked,
          // The member's own waker clones with no panic.
          Err(payload) => resume_unwind(
            payload
              .into_inner()
              .expect("a look holds the panic it hands back"),
          ),
        };
        match looked {
          Looked::Filled => Step::TakeWrite,
          Looked::Empty => self.park(Wait::Enlist, Step::EnlistWrite),
          Looked::Closed => Step::LetGo,
        }
      }
      Step::TakeWrite => {
        if self.stop.is_raised() {
          self.aborting = true;
          Step::EndWrite
        } else {
          self.write(Activity::Idle, None, false, false, Step::TakePoll)
        }
      }
      Step::TakePoll => self.take(ctx),
      Step::Lend => {
        let hands = self.hands.as_mut().expect("a member lends with its hands");
        let lent = hands.lend(&mut self.batch);
        drain(hands, ctx);
        match lent {
          Lent::Turn => Step::WorkingWrite,
          Lent::Nothing => Step::TakeWrite,
          Lent::Closed => Step::LetGo,
        }
      }
      Step::WorkingWrite => match self.heartbeat.set(Activity::Working, None, false, false) {
        Ok(()) => {
          self.turns += 1;
          Step::Begin
        }
        Err(Fenced) => Step::LetGo,
      },
      Step::Begin => {
        let hands = self.hands.as_mut().expect("a member begins with its hands");
        hands.begin();
        drain(hands, ctx);
        Step::Before
      }
      Step::Before => {
        let hands = self.hands.as_mut().expect("a member runs its hands");
        let ran = hands.run(&self.door_heartbeat, &self.door_beat);
        drain(hands, ctx);
        match ran {
          Ran::More => Step::Before,
          Ran::Call => {
            let state = DoorState {
              heartbeat: &self.door_heartbeat,
              beat: &self.door_beat,
              stop: &self.door_stop,
              closed: &mut self.door_closed,
              vacated: &self.door_vacated,
              dropped: &self.door_dropped,
            };
            let items = hands.with_doors(state, |items, _| items.to_vec());
            self.call = Some(Call::new(items));
            self.called = true;
            self.lost = false;
            Step::CallBegin
          }
          Ran::Done => Step::TakeWrite,
          ran => self.after(ran),
        }
      }
      Step::CallBegin => self.write(Activity::Working, Some(Stage::Work), true, false, Step::Act),
      Step::Act => self.act(ctx),
      Step::ActStall(_) => Step::Act,
      Step::AwaitCheck(gate) => {
        if ctx.gates.contains(&gate) {
          Step::Act
        } else {
          self.park(Wait::Gate(gate), Step::AwaitCheck(gate))
        }
      }
      Step::DoorWrite => self.write(
        Activity::Emitting,
        Some(Stage::Work),
        true,
        true,
        Step::DoorPoll,
      ),
      Step::DoorPoll => self.door(ctx),
      Step::CallEnd => {
        if let Some(call) = self.call.as_mut() {
          // A door that is still open is let go with its output.
          call.door = None;
        }
        let stage = self.lost.then_some(Stage::Work);
        self.write(Activity::Working, stage, false, false, Step::Conclude)
      }
      Step::Conclude => {
        let call = self.call.take().expect("a call ends once");
        let ended = call.ended.expect("a call that ends says how");
        let hands = self
          .hands
          .as_mut()
          .expect("a member concludes with its hands");
        hands.conclude(ended);
        drain(hands, ctx);
        Step::After
      }
      Step::After => {
        let hands = self.hands.as_mut().expect("a member runs its hands");
        let ran = hands.run(&self.door_heartbeat, &self.door_beat);
        drain(hands, ctx);
        self.after(ran)
      }
      Step::DropState => match ctx.plan.drop_of(self.member) {
        DropAct::Stall(gate) => Step::DropStall(gate),
        act => {
          self.drop_state(act, ctx);
          Step::After
        }
      },
      Step::DropStall(_) => {
        self.state = false;
        Step::After
      }
      Step::ReportWrite(unsealed) => match self.heartbeat.set(Activity::Idle, None, false, false) {
        Ok(()) => Step::ReportSend(unsealed),
        // The fact is never sealed.
        Err(Fenced) => Step::LetGo,
      },
      Step::ReportSend(unsealed) => {
        ctx.facts.push_back(unsealed.seal());
        Step::After
      }
      Step::FlushWrite => self.write(Activity::Emitting, None, false, false, Step::FlushPoll),
      Step::FlushPoll => {
        let hands = self
          .hands
          .as_mut()
          .expect("a member flushes with its hands");
        let polled = hands.poll_flush(&mut Context::from_waker(&self.waker));
        drain(hands, ctx);
        match polled {
          Poll::Ready(()) => Step::TakeWrite,
          Poll::Pending => self.park(Wait::Flush, Step::FlushWrite),
        }
      }
      Step::EndWrite => {
        let then = if !self.aborting && self.called {
          Step::Hook
        } else {
          Step::EndDrop
        };
        self.write(Activity::Working, None, false, false, then)
      }
      Step::Hook => match ctx.plan.hook_of(self.member.index()) {
        HookAct::Returns => Step::HookWrite,
        HookAct::Stall(gate) => Step::HookStall(gate),
      },
      Step::HookStall(_) => Step::HookWrite,
      Step::HookWrite => match self.heartbeat.progress() {
        Ok(()) => {
          ctx.finished.add();
          *ctx.hooks += 1;
          Step::EndDrop
        }
        Err(Fenced) => Step::LetGo,
      },
      Step::EndDrop => match ctx.plan.drop_of(self.member) {
        DropAct::Stall(gate) => Step::EndDropStall(gate),
        act => {
          self.drop_state(act, ctx);
          Step::EndIdle
        }
      },
      Step::EndDropStall(_) => {
        self.state = false;
        Step::EndIdle
      }
      Step::EndIdle => self.write(Activity::Idle, None, false, false, Step::ExitedFact),
      Step::ExitedFact => {
        let stopping = if self.aborting {
          Stopping::Aborting
        } else {
          Stopping::Graceful
        };
        ctx.facts.push_back(Fact::Exited {
          member: self.member,
          stopping,
        });
        self.end()
      }
      Step::LetGo => {
        self.let_go(ctx);
        Step::LastFact
      }
      Step::LastFact => {
        self.last_fact(ctx);
        Step::Ended
      }
      Step::Ended => Step::Ended,
    };
  }

  /// A task that was cancelled while it was parked, or at the end of its poll: what its frame
  /// held is let go, and its last fact is sent.
  pub(super) fn drop_task(&mut self, ctx: &mut Ctx<'_>) {
    self.parked = false;
    self.let_go(ctx);
    self.last_fact(ctx);
  }

  /// A write of the heartbeat, before `then`.
  fn write(
    &mut self,
    activity: Activity,
    stage: Option<Stage>,
    call: bool,
    door: bool,
    then: Step,
  ) -> Step {
    match self.heartbeat.set(activity, stage, call, door) {
      Ok(()) => then,
      Err(Fenced) => Step::LetGo,
    }
  }

  /// Parks on `wait` at the end of this poll; woken, it goes on at `resume`.
  fn park(&mut self, wait: Wait, resume: Step) -> Step {
    self.wait = wait;
    self.resume = resume;
    Step::Leave
  }

  /// The generation ends, with no fact.
  fn end(&mut self) -> Step {
    self.ended = true;
    self.hands = None;
    Step::Ended
  }

  /// A build's end: its fact.
  fn built(&mut self, built: Built, ctx: &mut Ctx<'_>) -> Step {
    let member = self.member;
    let unbuilt = match built {
      Built::State => {
        ctx.facts.push_back(Fact::Built(member));
        return Step::EnlistWrite;
      }
      Built::Later => Ok(Unbuilt::Later(Utf8Bytes::from_static(UNBUILT))),
      Built::Never => Ok(Unbuilt::Never(Utf8Bytes::from_static(UNBUILT))),
      Built::Panicked => Err(Utf8Bytes::from_static(UNBUILT)),
    };
    ctx.facts.push_back(Fact::Unbuilt(member, unbuilt));
    self.end()
  }

  /// One poll of the wait for work.
  fn take(&mut self, ctx: &mut Ctx<'_>) -> Step {
    let mut caught = Vec::new();
    let polled = self.receiver.poll_take(
      &mut Context::from_waker(&self.waker),
      &mut self.batch,
      ctx.quota,
      0,
      &mut caught,
    );
    tell_caught(ctx, caught);
    match polled {
      Poll::Ready(Took::Work) => Step::Lend,
      Poll::Ready(Took::Ended) => Step::EndWrite,
      Poll::Ready(Took::Closed) => Step::LetGo,
      Poll::Ready(Took::Unfilled) => unreachable!("a member takes from its cell once it is filled"),
      Poll::Ready(Took::Defect) => {
        // It ends as at a crash.
        ctx.told.push(Event::Defect(Defect::new(NO_LANE)));
        ctx.facts.push_back(Fact::Crashed(self.member));
        self.end()
      }
      Poll::Pending => self.park(Wait::Work, Step::TakeWrite),
    }
  }

  /// What one action of the hands calls for, after the call or where no call comes.
  fn after(&mut self, ran: Ran) -> Step {
    match ran {
      Ran::More => Step::After,
      Ran::Call => panic!("no second call comes in one turn"),
      Ran::DropState => Step::DropState,
      Ran::Report(unsealed) => {
        if self.lost {
          Step::ReportWrite(unsealed)
        } else {
          Step::ReportSend(unsealed)
        }
      }
      Ran::Exit => self.end(),
      Ran::Done => Step::FlushWrite,
    }
  }

  /// One act of the body's script; or, once an item's acts are done, its answer.
  fn act(&mut self, ctx: &mut Ctx<'_>) -> Step {
    let plan = ctx.plan;
    let call = self.call.as_mut().expect("an act comes in a call");
    let at = call.at;
    let item = call.items[at];
    let Some(&act) = plan.acts_of(item.id).get(call.act) else {
      // The item's acts are done: it is answered with its id, unless an act said otherwise.
      if !call.forget {
        let hands = self
          .hands
          .as_mut()
          .expect("a body answers through its hands");
        let state = DoorState {
          heartbeat: &self.door_heartbeat,
          beat: &self.door_beat,
          stop: &self.door_stop,
          closed: &mut self.door_closed,
          vacated: &self.door_vacated,
          dropped: &self.door_dropped,
        };
        let _ = hands.with_doors(state, |_, doors| {
          Doors::<Out, u64>::answer(doors, at, item.id)
        });
        drain(hands, ctx);
      }
      call.at += 1;
      call.act = 0;
      call.emits = 0;
      call.forget = false;
      if call.at < call.items.len() {
        return Step::Act;
      }
      call.ended = Some(Ended::returned(Ok(())));
      return Step::CallEnd;
    };
    call.act += 1;
    match act {
      Act::Emit | Act::PollEmit => {
        call.door = Some(Emit::new(at, (item.id, call.emits)));
        call.emits += 1;
        call.keeps = act == Act::PollEmit;
        Step::DoorWrite
      }
      Act::Await(gate) => {
        if ctx.gates.contains(&gate) {
          Step::Act
        } else if self.kind == MemberKind::Task {
          self.park(Wait::Gate(gate), Step::AwaitCheck(gate))
        } else {
          Step::ActStall(gate)
        }
      }
      Act::Withdrawn => {
        let hands = self.hands.as_mut().expect("a body reads through its hands");
        let state = DoorState {
          heartbeat: &self.door_heartbeat,
          beat: &self.door_beat,
          stop: &self.door_stop,
          closed: &mut self.door_closed,
          vacated: &self.door_vacated,
          dropped: &self.door_dropped,
        };
        let _ = hands.with_doors(state, |_, doors| Doors::<Out, u64>::is_withdrawn(doors, at));
        drain(hands, ctx);
        Step::Act
      }
      Act::Forget => {
        call.forget = true;
        Step::Act
      }
      Act::Panic => {
        call.ended = Some(Ended::panicked(Box::new(PANIC)));
        self.lost = true;
        Step::CallEnd
      }
      Act::Lose => {
        call.ended = Some(Ended::returned(Err(Fault::Fatal(LOSE))));
        self.lost = true;
        Step::CallEnd
      }
      Act::Fail => {
        call.ended = Some(Ended::returned(Err(Fault::Recoverable(FAIL))));
        ctx.faulted.extend(call.items.iter().map(|item| item.id));
        Step::CallEnd
      }
      Act::Stall(gate) => {
        if ctx.gates.contains(&gate) {
          Step::Act
        } else {
          Step::ActStall(gate)
        }
      }
    }
  }

  /// One poll of the open door.
  fn door(&mut self, ctx: &mut Ctx<'_>) -> Step {
    let call = self.call.as_mut().expect("a door is polled in a call");
    let mut emit = call.door.take().expect("a door's poll has its emit");
    let hands = self.hands.as_mut().expect("a body emits through its hands");
    let mut cx = Context::from_waker(&self.waker);
    let state = DoorState {
      heartbeat: &self.door_heartbeat,
      beat: &self.door_beat,
      stop: &self.door_stop,
      closed: &mut self.door_closed,
      vacated: &self.door_vacated,
      dropped: &self.door_dropped,
    };
    let polled = hands.with_doors(state, |_, doors| {
      Doors::<Out, u64>::poll_emit(doors, &mut cx, &mut emit)
    });
    drain(hands, ctx);
    match polled {
      // Sent, or handed back: the door answered.
      Poll::Ready(_) => self.write(Activity::Working, Some(Stage::Work), true, false, Step::Act),
      Poll::Pending if call.keeps => {
        // The door stays open, and the body goes on.
        call.door = Some(emit);
        Step::Act
      }
      // The stop signal is raised: the door answers `Stopping`, and its output is handed back.
      Poll::Pending if self.stop.is_raised() => {
        self.write(Activity::Working, Some(Stage::Work), true, false, Step::Act)
      }
      Poll::Pending => {
        call.door = Some(emit);
        self.park(Wait::Door, Step::DoorWrite)
      }
    }
  }

  /// The state's drop, as its act says; a drop that panics is caught, and told as `Drop`.
  fn drop_state(&mut self, act: DropAct, ctx: &mut Ctx<'_>) {
    self.state = false;
    if act == DropAct::Panic {
      let mut caught = Vec::new();
      let_go(Brittle, CallbackKind::Drop, &mut caught);
      tell_caught(ctx, caught);
    }
  }

  /// Lets go of what it holds: a batch that it took and did not lend goes through the lend, which
  /// settles it; then each payload, its state and its batch, each under a catch.
  fn let_go(&mut self, ctx: &mut Ctx<'_>) {
    if let Some(hands) = self.hands.as_mut()
      && !self.batch.is_empty()
    {
      let _ = hands.lend(&mut self.batch);
      drain(hands, ctx);
    }
    self.call = None;
    self.hands = None;
    if self.state {
      let act = match ctx.plan.drop_of(self.member) {
        DropAct::Panic => DropAct::Panic,
        DropAct::Returns | DropAct::Stall(_) => DropAct::Returns,
      };
      self.drop_state(act, ctx);
    }
  }

  /// Its last fact, where its heartbeat holds the mark: a thread's `Late`, a task's `Crashed`. A
  /// generation whose cells a stop's grace closed, with no fence, tells nothing.
  fn last_fact(&mut self, ctx: &mut Ctx<'_>) {
    if self.heartbeat.is_fenced() {
      let fact = match self.kind {
        MemberKind::Thread => Fact::Late(self.member),
        MemberKind::Task => Fact::Crashed(self.member),
      };
      ctx.facts.push_back(fact);
    }
    self.ended = true;
  }
}

/// Tells what the hands caught, and their defects.
fn drain(hands: &mut SimHands, ctx: &mut Ctx<'_>) {
  tell_caught(ctx, hands.caught());
  ctx
    .told
    .extend(hands.defects().into_iter().map(Event::Defect));
}

/// Tells each caught panic, with the name of its call.
fn tell_caught(ctx: &mut Ctx<'_>, caught: Vec<Caught>) {
  ctx.told.extend(caught.into_iter().map(|caught| {
    let call = caught.call;
    Event::CallbackPanicked(CallbackPanic::caught(call, caught.into_payload()))
  }));
}
