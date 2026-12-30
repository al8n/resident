//! A member's side of a turn's doors: emit, request, answer, and give up.

use core::{
  any::Any,
  cell::RefCell,
  mem,
  panic::AssertUnwindSafe,
  task::{Context, Poll},
};
use std::panic::{catch_unwind, resume_unwind};

#[cfg(all(test, not(loom)))]
use super::tests;
use super::{
  asking::Cleanup,
  hands::{note, withdrawn},
  way::{
    DoorState, Downward, Filed, Flushed, Out, Parks, Stepped, close_lane, emitted,
    evict_request_cell, finish_fenced, flush, flush_once, is_lane_closed, raise_flusher,
    release_park_rejected, settled_mark,
  },
};
use crate::{
  Activity, AlreadySettled, CallbackKind, Claim, Displacement, Downstream, EmitError, Outcome,
  Parent, Stopping, Unanswered,
  after::After,
  catch::{Caught, let_go},
  cell::{Looked, Taken, keep},
  claim::{Claims, Settlement},
  fact::Stage,
  heartbeat::{Beat, Heartbeat},
  ledger::{Input, Ledger},
  requests::{
    GenRequestCell, ParkError, ParkedRequest, PolledReserve, ReleaseReserve, RequestDrive,
    RequestStep, ServiceCell,
  },
  stop::{Ends, StopSignal},
  sync::{AtomicBool, Ordering},
  work::{Doors, Emit, EmitStep},
};

/// A member's side of a turn's doors: its ledger, its claims, the way below, what each item is
/// filed under, the generation's heartbeat, stop signal and flags, and what a caller's code
/// panicked with at those doors.
pub(crate) struct MemberDoors<'t, G: Claim, D> {
  ledger: &'t mut Ledger,
  claims: &'t Claims<G>,
  /// The generation's downstream cell, the team's late marks, its flusher's waker and its record.
  pub(super) way: Downward<'t, D, G::Origin>,
  /// What each item lent to the turn is filed under, at its place.
  filed: &'t [Filed<G::Origin>],
  pub(super) heartbeat: &'t Heartbeat,
  /// The word the member last wrote into its heartbeat.
  pub(super) beat: &'t Beat,
  pub(super) stop: &'t StopSignal,
  /// The lanes that an earlier door of this generation read `Closed` for, by their index.
  closed: &'t mut [bool],
  /// Whether a downstream panic vacated the generation's cell during this turn.
  pub(super) vacated: &'t AtomicBool,
  /// Whether the body let go of a polled door before it answered.
  pub(super) dropped: &'t AtomicBool,
  pub(super) request: &'t GenRequestCell,
  services: &'t ServiceCell,
  /// Whether the body let go of a polled request door before it answered.
  pub(super) request_dropped: &'t AtomicBool,
  /// What a caller's code panicked with, at these doors, each under the name of its call. It is
  /// the member's own, and shared with nobody: `is_withdrawn` has `&self`, and borrows it only to
  /// append what a reading caught, once the claim's code has returned.
  pub(super) caught: RefCell<Vec<Caught>>,
  /// What the settles of a stream's item left to be finished at the turn's boundary: held as
  /// `caught` is, since a reading of a withdrawal can settle a claim too.
  after: RefCell<After<G::Origin>>,
  /// Why the turn's stream is interrupted at its boundary, where a door gave it up.
  pub(super) cause: Option<Displacement>,
  /// Whether these are a `finish`'s doors. An output goes below as a tail, filed under the one
  /// entry of `filed`, whose item was settled before: no claim is read for it, the ledger hears
  /// nothing, and the clone goes out for an act that names no item.
  tail: bool,
}

impl<'t, G: Claim, D> MemberDoors<'t, G, D> {
  /// The doors of one turn of `ledger`'s, over `claims`; its outputs go downstream through `way`,
  /// each filed under its item's place in `filed`, writing the generation's heartbeat and reading
  /// its stop signal and flags through `state`.
  pub(crate) fn new(
    ledger: &'t mut Ledger,
    claims: &'t Claims<G>,
    way: Downward<'t, D, G::Origin>,
    filed: &'t [Filed<G::Origin>],
    state: DoorState<'t>,
  ) -> Self {
    Self {
      ledger,
      claims,
      way,
      filed,
      heartbeat: state.heartbeat,
      beat: state.beat,
      stop: state.stop,
      closed: state.closed,
      vacated: state.vacated,
      dropped: state.dropped,
      request: state.request,
      services: state.services,
      request_dropped: state.request_dropped,
      caught: RefCell::new(Vec::new()),
      after: RefCell::new(After::default()),
      cause: None,
      tail: false,
    }
  }

  /// The same doors, for a `finish`: `filed` has the one entry that its outputs are filed under.
  pub(crate) const fn of_a_tail(mut self) -> Self {
    self.tail = true;
    self
  }

  /// Shared cleanup handle for [`park::in_call`](crate::park::in_call), copying only shared
  /// references.
  pub(super) const fn cleanup(&self) -> Cleanup<'t, D, G::Origin> {
    Cleanup {
      heartbeat: self.heartbeat,
      beat: self.beat,
      way: self.way,
      dropped: self.dropped,
      vacated: self.vacated,
      request: self.request,
      request_dropped: self.request_dropped,
    }
  }

  /// What tells the body that its member is to end, copying only shared references.
  pub(super) const fn ends(&self) -> Ends<'t> {
    Ends::new(self.stop, self.heartbeat)
  }

  /// Whether the item at `at` is one of a stream's.
  fn is_streamed(&self, at: usize) -> bool {
    self.filed.get(at).is_some_and(|filed| filed.first.streamed)
  }

  /// The team gives the item at `at` up, with `outcome`: ONE take of its claim, which is settled
  /// so through the claims' door; its `settled` mark is told as any settled mark is, from its
  /// place, and one poll of the flush follows a mark told on the member's clone; and the ledger is
  /// told that the item left the turn. A take that finds nothing tells nothing: the item was
  /// settled before.
  ///
  /// A stream's item whose output could not go below gives its stream up too, at the turn's
  /// boundary: what follows it would be emitted past a gap. One that a stop gave up does not: what
  /// is queued behind it is the stop's.
  ///
  /// A tail has no item in hand: nothing is given up for it.
  fn give_up<O>(&mut self, at: usize, outcome: Unanswered<G::Fault>)
  where
    D: Downstream<G::Origin, O>,
  {
    if self.tail {
      return;
    }
    let Some(claim) = self.claims.take(at) else {
      return;
    };
    if self.is_streamed(at) && matches!(outcome, Unanswered::Displaced(Displacement::Undelivered)) {
      note(&mut self.cause, Displacement::GivenUp);
    }
    let caught = self.caught.get_mut();
    let Settlement {
      mark, own, after, ..
    } = self.claims.settle_taken(
      at,
      claim,
      outcome,
      Outcome::Unanswered,
      |_| {},
      &self.way.record.tally,
      caught,
    );
    self.after.get_mut().join(after);
    if settled_mark::<G, O, D>(self.way, self.claims, at, mark, caught) {
      let _ = flush_once::<G::Origin, O, D>(self.way, self.heartbeat, self.beat, caught);
    }
    if let Some(own) = own {
      let_go(own, CallbackKind::Drop, caught);
    }
    // Empty, and so with nothing allocated: an item given up is recorded, and calls for nothing.
    let mut recorded = Vec::new();
    self.ledger.handle(Input::GivenUp(at), &mut recorded);
    debug_assert!(
      recorded.is_empty(),
      "an item given up is recorded, and calls for nothing"
    );
  }

  /// A door is let go while a waiter stands in the member's cell: the flush that the door still
  /// waited for is nobody's now, so the team's flusher is called, and its next round goes on from
  /// it. This comes as the door goes, and not with the poll's cleanup: the next door of the same
  /// poll may take that waiter out before, a poll that unwinds is cleaned up by nobody, and a poll
  /// may go on for long. Where the door waited for a clone, that is a round for nothing.
  ///
  /// The call is made under `Emitting`, with the door bit clear, so that a waker of the runtime's
  /// that hangs blames no item. A write that meets the fence is ignored: whoever takes the
  /// generation back calls the flusher too.
  fn leave_the_flush(&self) {
    let stage = self.ledger.stage();
    let _ = self
      .heartbeat
      .set(self.beat, Activity::Emitting, stage, true, false);
    // Empty, and so with nothing allocated, unless the waker panicked. The doors are not borrowed
    // while it runs.
    let mut caught = Vec::new();
    raise_flusher(self.way, &mut caught);
    if !caught.is_empty() {
      self.caught.borrow_mut().append(&mut caught);
    }
  }

  /// A request's door is let go while its reply rests in the member's cell: the request was sent,
  /// and nobody waits for its answer now. Its service reads it withdrawn from here on. This comes as
  /// the door goes, and not with the poll's cleanup, since a poll may go on for long. What the reply
  /// holds of a caller's still waits for that cleanup.
  ///
  /// A withdrawal may run a waker of the service's: it is made under `Requesting`, with the door bit
  /// clear, so that one that hangs blames no item. A write that meets the fence is ignored: whoever
  /// takes the generation back withdraws the reply that it finds here, and one that is out goes
  /// here.
  fn withdraw_the_request(&self) {
    let stage = self.ledger.stage();
    let _ = self
      .heartbeat
      .set(self.beat, Activity::Requesting, stage, true, false);
    let Some((mut reply, waker)) = self.request.take_reply() else {
      return;
    };
    // Empty, and so with nothing allocated, unless a waker panicked. The doors are not borrowed
    // while it runs.
    let mut caught = Vec::new();
    reply.withdraw(&mut caught);
    match self.request.park(ParkedRequest::Reply(reply), waker) {
      Ok(()) => {}
      Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
        let_go(waker, CallbackKind::Waker, &mut caught);
        match thing {
          ParkedRequest::Reply(reply) => reply.drop_catching(&mut caught),
          ParkedRequest::Reserve(reserve) => reserve.release(&mut caught),
        }
      }
    }
    if !caught.is_empty() {
      self.caught.borrow_mut().append(&mut caught);
    }
  }

  /// The write of a door that its body let go of: `Working`, with the call bit, and with the door
  /// bit clear. What the body does in the rest of that poll is the body's own time, and no longer
  /// a wait of that door's. A write that meets the fence is ignored: the poll's end meets it again.
  fn write_let_go(&self) {
    let stage = self.ledger.stage();
    let _ = self
      .heartbeat
      .set(self.beat, Activity::Working, stage, true, false);
  }

  /// Takes out what a caller's code panicked with at these doors, each with the name of its call,
  /// for whoever tells the observer.
  pub(crate) fn caught(&mut self) -> Vec<Caught> {
    mem::take(self.caught.get_mut())
  }

  /// Takes out what the settles at these doors left to be finished, for the turn's boundary.
  pub(crate) fn after(&mut self) -> After<G::Origin> {
    mem::take(self.after.get_mut())
  }

  /// Looks into an empty downstream cell with `cx`'s waker, as a door waits for a refilled clone.
  /// Where a clone rests again, the next step starts at `Begin`; where the cell is closed, it
  /// enters the closed-cell write; where still empty, it enters `StopWrite` if the stop is raised
  /// and parks otherwise. A waker clone that panics gives the item up, drops the unsent output
  /// under a catch, and lets the panic go on.
  fn look_vacated<O>(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>>
  where
    D: Downstream<G::Origin, O>,
  {
    let at = emit.at;
    match self.way.cell.look(cx.waker(), self.caught.get_mut()) {
      Ok(Looked::Filled) => {
        emit.step = EmitStep::Begin;
        Stepped::Go
      }
      Ok(Looked::Closed) => {
        emit.step = EmitStep::ClosedCellWrite;
        Stepped::Go
      }
      Ok(Looked::Empty) => {
        if self.stop.is_raised() {
          if let Some(waiter) = self.way.cell.clear_waiter() {
            let_go(waiter, CallbackKind::Waker, self.caught.get_mut());
          }
          emit.step = EmitStep::StopWrite;
          Stepped::Go
        } else {
          // This live door parked its refill waiter in the cell: clear any dropped-door mark from
          // an earlier door in the same poll so cleanup preserves this live wait.
          self.dropped.store(false, Ordering::Relaxed);
          emit.step = EmitStep::Begin;
          Stepped::Park
        }
      }
      Err(panic) => {
        let stage = self.ledger.stage();
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_ok()
        {
          self.give_up::<O>(at, Unanswered::Displaced(Displacement::Undelivered));
        }
        if let Some(output) = emit.output.take() {
          let_go(output, CallbackKind::Drop, self.caught.get_mut());
        }
        if let Some(panic) = panic.into_inner() {
          resume_unwind(panic);
        }
        emit.step = EmitStep::Begin;
        Stepped::Done(Ok(()))
      }
    }
  }

  /// Polls `poll_flush` on `out` inside an `emit` whose output has already gone below, moving
  /// `emit` to its next step.
  fn poll_flush_in_emit<O>(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
    out: Out<'_, D, G::Origin>,
    parks: Parks,
  ) -> Stepped<Result<(), EmitError<O>>>
  where
    D: Downstream<G::Origin, O>,
  {
    match flush::<G::Origin, O, D>(out, cx, parks, self.caught.get_mut()) {
      Flushed::Ready => {
        emit.step = EmitStep::SentWrite;
        Stepped::Go
      }
      Flushed::Closed => {
        emit.step = EmitStep::ClosedCellWrite;
        Stepped::Go
      }
      Flushed::Pending => {
        if self.stop.is_raised() {
          if let Some(waiter) = self.way.cell.clear_waiter() {
            let_go(waiter, CallbackKind::Waker, self.caught.get_mut());
          }
          emit.step = EmitStep::StopWrite;
          Stepped::Go
        } else {
          // This live door parked its flush waiter in the cell: clear any dropped-door mark from
          // an earlier door in the same poll so cleanup preserves this live wait.
          self.dropped.store(false, Ordering::Relaxed);
          emit.step = EmitStep::Begin;
          Stepped::Park
        }
      }
    }
  }

  /// The act of one `emit` poll, after the write of `Emitting`: polls `poll_ready` and `send`
  /// where the output is still held, and `poll_flush` once it is sent. Every outcome moves `emit`
  /// to its next step (a write of `Working`, or `Begin` before `Park`).
  fn poll_emit_act<O>(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>>
  where
    D: Downstream<G::Origin, O>,
  {
    let at = emit.at;
    let Some(output) = emit.output.take() else {
      return match Out::flushing(self.way, cx.waker()) {
        Taken::Held((out, parks)) => self.poll_flush_in_emit(cx, emit, out, parks),
        Taken::Nothing => self.look_vacated(cx, emit),
        Taken::Closed => {
          emit.step = EmitStep::ClosedCellWrite;
          Stepped::Go
        }
      };
    };
    // The clone is out for this item's emit: a reclaim that closes the cell meanwhile names it. A
    // tail's item was settled before, and its mark waits for no act.
    let place = self
      .filed
      .get(at)
      .map(|filed| filed.first)
      .filter(|_| !self.tail);
    let mut out = match Out::of(self.way, place) {
      Taken::Held(out) => out,
      Taken::Nothing => {
        emit.output = Some(output);
        return self.look_vacated(cx, emit);
      }
      Taken::Closed => {
        emit.output = Some(output);
        emit.step = EmitStep::ClosedCellWrite;
        return Stepped::Go;
      }
    };
    let caught = self.caught.get_mut();
    if !mem::replace(&mut emit.polled, true) && out.parked.is_some() {
      // An earlier door left its wait in this clone: this door polls a fresh one. The closure
      // reads the clone, which is vacated on panic.
      let fresh = match catch_unwind(AssertUnwindSafe(|| D::clone(out.downstream()))) {
        Ok(fresh) => fresh,
        Err(payload) => {
          self.way.record.faulted();
          caught.push(Caught::new(CallbackKind::Clone, payload));
          out.vacate(caught);
          self.vacated.store(true, Ordering::Relaxed);
          emit.output = Some(output);
          emit.step = EmitStep::PanickedWrite;
          return Stepped::Go;
        }
      };
      let left = mem::replace(out.downstream(), fresh);
      out.spent(caught);
      let_go(left, CallbackKind::Drop, caught);
    }
    let Some(filed) = self.filed.get(at) else {
      out.put(caught);
      emit.output = Some(output);
      emit.step = EmitStep::ClosedCellWrite;
      return Stepped::Go;
    };
    let parent = if self.tail {
      // Under the hook's own member: in a keyed team, another may have worked the item.
      Parent::filed(&filed.origin, filed.first, self.way.by).after_the_last()
    } else {
      filed.parent()
    };
    // Should the downstream's own code unwind, the clone goes back as one that this door's wait
    // may be pending in.
    if let Err(panic) = out.attend(cx.waker(), caught) {
      // The clone of this poll's waker panicked: the clone goes back with the wait it held. The
      // output never went below, and the team gives its item up before the panic goes on, so that
      // a body that catches the panic and answers the item finds it settled. Then the output is
      // let go under a catch, so that no drop of the caller's runs inside the unwind, and the
      // panic goes on, as it was.
      if out.parked.is_some() {
        self.dropped.store(true, Ordering::Relaxed);
      }
      out.put(caught);
      let stage = self.ledger.stage();
      if self
        .heartbeat
        .set(self.beat, Activity::Working, stage, true, false)
        .is_ok()
      {
        self.give_up::<O>(at, Unanswered::Displaced(Displacement::Undelivered));
      }
      let_go(output, CallbackKind::Drop, self.caught.get_mut());
      resume_unwind(panic);
    }
    // Another party's code may have run with the clone out: the drops of a spent waker and of a
    // changed clone above, and the clone of this poll's waker. A reclaim that landed inside it
    // closed the cell: the door calls the downstream no more, and hands its output back, as a door
    // that finds its cell closed does.
    if out.way.cell.is_closed() {
      out.put(caught);
      emit.output = Some(output);
      emit.step = EmitStep::ClosedCellWrite;
      return Stepped::Go;
    }
    // The closure holds the clone, which is vacated on panic, and the door's context.
    let ready = catch_unwind(AssertUnwindSafe(|| out.downstream().poll_ready(cx, parent)));
    let ready = match ready {
      Ok(ready) => ready,
      Err(payload) => {
        self.way.record.faulted();
        caught.push(Caught::new(CallbackKind::PollReady, payload));
        out.vacate(caught);
        self.vacated.store(true, Ordering::Relaxed);
        emit.output = Some(output);
        emit.step = EmitStep::PanickedWrite;
        return Stepped::Go;
      }
    };
    match ready {
      Poll::Pending => {
        // This live door is parking its wait in the cell: clear any dropped-door mark from an
        // earlier door in the same poll so cleanup does not replace this door's clone.
        let had_dropped = self.dropped.swap(false, Ordering::Relaxed);
        // A clone that came back to a closed cell was let go with the wait its `poll_ready`
        // parked, and nothing would wake this door: it enters the closed-cell path.
        if !out.put(caught) {
          emit.output = Some(output);
          emit.step = EmitStep::ClosedCellWrite;
          return Stepped::Go;
        }
        if had_dropped && let Some(waiter) = self.way.cell.clear_waiter() {
          let_go(waiter, CallbackKind::Waker, caught);
        }
        emit.output = Some(output);
        if self.stop.is_raised() {
          // This door is stopping rather than parking a live wait: mark its readiness wait for
          // between-poll cleanup so an async body that parks elsewhere does not hold the permit.
          self.dropped.store(true, Ordering::Relaxed);
          emit.step = EmitStep::StopWrite;
          return Stepped::Go;
        }
        emit.step = EmitStep::Begin;
        return Stepped::Park;
      }
      Poll::Ready(Err(_)) => {
        close_lane(self.closed, parent.lane_index());
        out.refused(caught);
        emit.output = Some(output);
        emit.step = EmitStep::ClosedWrite;
        return Stepped::Go;
      }
      Poll::Ready(Ok(())) => {}
    }
    // `poll_ready` is a caller's code: a reclaim that landed inside it closed the cell. The door
    // calls the downstream no more: the clone goes back to the closed cell, which lets it go with
    // the room it took, and the output is handed back.
    if out.way.cell.is_closed() {
      out.put(caught);
      emit.output = Some(output);
      emit.step = EmitStep::ClosedCellWrite;
      return Stepped::Go;
    }
    // The closure holds the clone, which is vacated on panic, and the output, which the send takes.
    let sent = catch_unwind(AssertUnwindSafe(|| out.downstream().send(parent, output)));
    match sent {
      Ok(Ok(())) => self.way.record.sent(),
      Ok(Err(closed)) => {
        self.way.record.sent();
        close_lane(self.closed, parent.lane_index());
        out.refused(caught);
        emit.output = Some(closed.into_inner());
        emit.step = EmitStep::ClosedWrite;
        return Stepped::Go;
      }
      Err(payload) => {
        self.way.record.faulted();
        caught.push(Caught::new(CallbackKind::Send, payload));
        if !self.tail {
          emitted(self.ledger, at);
        }
        out.vacate(caught);
        self.vacated.store(true, Ordering::Relaxed);
        emit.step = EmitStep::PanickedWrite;
        return Stepped::Go;
      }
    }
    if !self.tail {
      emitted(self.ledger, at);
    }
    // The send has ended, and the wait that this door's `poll_ready` answered `Ready` from is
    // spent. Its waker comes off the clone, and the clone goes back first, which ends the act that
    // named the item; only then is the waker let go. Its drop is another party's code: a reclaim
    // that lands inside it finds no act in flight, and tells that item's mark at once. The flush
    // takes the clone again, and a cell closed by then is called no more.
    let spent = out.parked.take();
    let back = out.put(caught);
    if let Some(spent) = spent {
      #[cfg(all(test, not(loom)))]
      tests::hook(tests::Hook::WhileTheSpentWakerGoes);
      let_go(spent, CallbackKind::Waker, caught);
    }
    if !back {
      emit.step = EmitStep::ClosedCellWrite;
      return Stepped::Go;
    }
    match Out::flushing(self.way, cx.waker()) {
      Taken::Held((out, parks)) => self.poll_flush_in_emit(cx, emit, out, parks),
      Taken::Nothing => self.look_vacated(cx, emit),
      Taken::Closed => {
        emit.step = EmitStep::ClosedCellWrite;
        Stepped::Go
      }
    }
  }

  /// Restores `Working`, drops pending request values under a catch, and resumes a caught waker
  /// or poll panic back to the body after every reserve or reply held out has been let go.
  fn unwind_request(
    &mut self,
    stage: Option<Stage>,
    request: &mut dyn RequestDrive,
    payload: Box<dyn Any + Send>,
  ) -> ! {
    self.request_dropped.store(false, Ordering::Relaxed);
    let _ = self
      .heartbeat
      .set(self.beat, Activity::Working, stage, true, false);
    request.drop_pending(self.caught.get_mut());
    resume_unwind(payload);
  }

  /// Starts an owned reserve under the service cell's lock and parks it in the request cell.
  fn start_request_reserve(
    &mut self,
    cx: &mut Context<'_>,
    request: &mut dyn RequestDrive,
    stage: Option<Stage>,
  ) -> Stepped<()> {
    if self.stop.is_raised() || self.heartbeat.is_fenced() || self.request.is_closed() {
      request.set_step(RequestStep::StopWrite);
      return Stepped::Go;
    }
    let reserve = match request.start_reserve(self.services) {
      Ok(reserve) => reserve,
      Err(refusal) => {
        request.set_step(RequestStep::RefusedWrite(refusal));
        return Stepped::Go;
      }
    };
    let waker = match keep(None, cx.waker(), self.caught.get_mut()) {
      Ok(waker) => waker,
      Err((kept, payload)) => {
        reserve.release(self.caught.get_mut());
        if let Some(kept) = kept {
          let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        }
        self.unwind_request(stage, request, payload);
      }
    };
    match self.request.park(ParkedRequest::Reserve(reserve), waker) {
      Ok(()) => {
        request.set_step(RequestStep::ReserveWrite);
        Stepped::Go
      }
      Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
        release_park_rejected(thing, waker, request, self.caught.get_mut());
        request.set_step(RequestStep::StopWrite);
        Stepped::Go
      }
    }
  }

  /// Takes the parked reserve out of the request cell, polls it under a catch, sends when ready,
  /// and parks the reserve or the reply receiver back in the cell.
  fn poll_request_reserve(
    &mut self,
    cx: &mut Context<'_>,
    request: &mut dyn RequestDrive,
    stage: Option<Stage>,
  ) -> Stepped<()> {
    if self.stop.is_raised() || self.heartbeat.is_fenced() {
      request.set_step(RequestStep::ReserveWrite);
      return Stepped::Go;
    }
    let (mut reserve, kept) = match self.request.take() {
      Taken::Closed => {
        request.set_step(RequestStep::StopWrite);
        return Stepped::Go;
      }
      Taken::Nothing => {
        if self.stop.is_raised() || self.heartbeat.is_fenced() {
          request.set_step(RequestStep::StopWrite);
        } else {
          request.set_step(RequestStep::StartReserveWrite);
        }
        return Stepped::Go;
      }
      Taken::Held((ParkedRequest::Reserve(reserve), kept)) => (reserve, kept),
      Taken::Held((ParkedRequest::Reply(reply), kept)) => {
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        request.stash_reply(reply);
        request.set_step(RequestStep::StopWrite);
        return Stepped::Go;
      }
    };
    if self.stop.is_raised() || self.heartbeat.is_fenced() {
      reserve.release(self.caught.get_mut());
      let_go(kept, CallbackKind::Waker, self.caught.get_mut());
      request.set_step(RequestStep::StopWrite);
      return Stepped::Go;
    }
    let polled = {
      let caught = self.caught.get_mut();
      // The closure polls the parked reserve and may send through it; `reserve` stays intact on
      // unwind so it is released outside the unwind before the panic goes on to the body.
      catch_unwind(AssertUnwindSafe(|| {
        request.poll_reserve(cx, &mut reserve, caught)
      }))
    };
    match polled {
      Err(payload) => {
        reserve.release(self.caught.get_mut());
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        self.unwind_request(stage, request, payload);
      }
      Ok(PolledReserve::Pending) => {
        let waker = match keep(Some(kept), cx.waker(), self.caught.get_mut()) {
          Ok(waker) => waker,
          Err((kept, payload)) => {
            reserve.release(self.caught.get_mut());
            if let Some(kept) = kept {
              let_go(kept, CallbackKind::Waker, self.caught.get_mut());
            }
            self.unwind_request(stage, request, payload);
          }
        };
        match self.request.park(ParkedRequest::Reserve(reserve), waker) {
          Ok(()) => {
            if self.stop.is_raised() || self.heartbeat.is_fenced() {
              request.set_step(RequestStep::ReserveWrite);
              Stepped::Go
            } else {
              self.request_dropped.store(false, Ordering::Relaxed);
              request.set_step(RequestStep::ReserveWrite);
              Stepped::Park
            }
          }
          Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
            release_park_rejected(thing, waker, request, self.caught.get_mut());
            request.set_step(RequestStep::StopWrite);
            Stepped::Go
          }
        }
      }
      Ok(PolledReserve::Refused(refusal)) => {
        reserve.release(self.caught.get_mut());
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        request.set_step(RequestStep::RefusedWrite(refusal));
        Stepped::Go
      }
      Ok(PolledReserve::Sent(reply)) => {
        reserve.release(self.caught.get_mut());
        let waker = match keep(Some(kept), cx.waker(), self.caught.get_mut()) {
          Ok(waker) => waker,
          Err((kept, payload)) => {
            reply.drop_catching(self.caught.get_mut());
            if let Some(kept) = kept {
              let_go(kept, CallbackKind::Waker, self.caught.get_mut());
            }
            self.unwind_request(stage, request, payload);
          }
        };
        match self.request.park(ParkedRequest::Reply(reply), waker) {
          Ok(()) => {
            request.set_step(RequestStep::ReplyWrite);
            Stepped::Go
          }
          Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
            release_park_rejected(thing, waker, request, self.caught.get_mut());
            request.set_step(RequestStep::StopWrite);
            Stepped::Go
          }
        }
      }
    }
  }

  /// Takes the parked reply receiver out of the request cell, polls it under a catch, and either
  /// moves to the final `Working` write or re-parks it.
  fn poll_request_reply(
    &mut self,
    cx: &mut Context<'_>,
    request: &mut dyn RequestDrive,
    stage: Option<Stage>,
  ) -> Stepped<()> {
    if self.stop.is_raised() || self.heartbeat.is_fenced() {
      request.set_step(RequestStep::ReplyWrite);
      return Stepped::Go;
    }
    let (mut reply, kept) = match self.request.take() {
      Taken::Closed | Taken::Nothing => {
        request.set_step(RequestStep::StopWrite);
        return Stepped::Go;
      }
      Taken::Held((ParkedRequest::Reply(reply), kept)) => (reply, kept),
      Taken::Held((ParkedRequest::Reserve(reserve), kept)) => {
        reserve.release(self.caught.get_mut());
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        request.set_step(RequestStep::StopWrite);
        return Stepped::Go;
      }
    };
    if self.stop.is_raised() || self.heartbeat.is_fenced() {
      let_go(kept, CallbackKind::Waker, self.caught.get_mut());
      request.stash_reply(reply);
      request.set_step(RequestStep::StopWrite);
      return Stepped::Go;
    }
    // The closure polls the parked reply receiver alone; `reply` stays intact on unwind so it is
    // dropped on this thread under a `Drop` catch before the panic goes on to the body.
    let polled = catch_unwind(AssertUnwindSafe(|| request.poll_reply(cx, &mut reply)));
    match polled {
      Err(payload) => {
        reply.drop_catching(self.caught.get_mut());
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        self.unwind_request(stage, request, payload);
      }
      Ok(Poll::Ready(())) => {
        let_go(kept, CallbackKind::Waker, self.caught.get_mut());
        reply.drop_catching(self.caught.get_mut());
        request.set_step(RequestStep::AnsweredWrite);
        Stepped::Go
      }
      Ok(Poll::Pending) => {
        let waker = match keep(Some(kept), cx.waker(), self.caught.get_mut()) {
          Ok(waker) => waker,
          Err((kept, payload)) => {
            reply.drop_catching(self.caught.get_mut());
            if let Some(kept) = kept {
              let_go(kept, CallbackKind::Waker, self.caught.get_mut());
            }
            self.unwind_request(stage, request, payload);
          }
        };
        match self.request.park(ParkedRequest::Reply(reply), waker) {
          Ok(()) => {
            if self.stop.is_raised() || self.heartbeat.is_fenced() {
              request.set_step(RequestStep::ReplyWrite);
              Stepped::Go
            } else {
              self.request_dropped.store(false, Ordering::Relaxed);
              request.set_step(RequestStep::ReplyWrite);
              Stepped::Park
            }
          }
          Err(ParkError::Closed(thing, waker) | ParkError::Occupied(thing, waker)) => {
            release_park_rejected(thing, waker, request, self.caught.get_mut());
            request.set_step(RequestStep::StopWrite);
            Stepped::Go
          }
        }
      }
    }
  }
}

impl<O, G: Claim, D: Downstream<G::Origin, O>> Doors<O, G::Answer> for MemberDoors<'_, G, D> {
  /// Past the fence each item that the body did not answer is the team's: it reads as settled from
  /// then on, as every other door says of it, whether the team has taken its claim by now or not.
  fn is_answered(&self, at: usize) -> bool {
    self.heartbeat.is_fenced() || !self.claims.holds(at)
  }

  fn is_given_up(&self, at: usize) -> bool {
    <Self as Doors<O, G::Answer>>::is_answered(self, at) && !self.ledger.is_answered(at)
  }

  /// A caller's `is_withdrawn` that panics reads `false`, and its payload is kept under that
  /// call's name: no code of a claim's unwinds a body. A withdrawal reads `true` only where the
  /// claim is still unsettled after the reading: a settlement by the supervisor during the reading
  /// comes first, as does the fence, past which the item reads as settled; and a `settle` that the
  /// reading made, where its claim came back to a closed cell, is kept under its own name.
  ///
  /// What the reading caught is kept apart, and joins the doors' own once the claim has answered:
  /// the doors are not borrowed while the claim's code runs, so a claim that reads a sibling's
  /// withdrawal through these same doors finds them free.
  fn is_withdrawn(&self, at: usize) -> bool {
    // Empty, and so with nothing allocated, unless a call of the caller's panicked.
    let mut caught = Vec::new();
    let owes = |after| self.after.borrow_mut().join(after);
    let answer = withdrawn::<G, O, D>(self.claims, self.way, at, owes, &mut caught);
    if !caught.is_empty() {
      self.caught.borrow_mut().append(&mut caught);
    }
    answer && !self.heartbeat.is_fenced()
  }

  fn is_stopping(&self) -> bool {
    Ends::new(self.stop, self.heartbeat).is_stopping()
  }

  fn door_dropped(&self) {
    self.dropped.store(true, Ordering::Relaxed);
    if self.way.cell.has_waiter() {
      self.leave_the_flush();
    }
    self.write_let_go();
  }

  fn request_dropped(&self) {
    self.request_dropped.store(true, Ordering::Relaxed);
    if self.request.has_parked() {
      self.withdraw_the_request();
    }
    self.write_let_go();
  }

  fn give_up_stream(&mut self) {
    if self.is_streamed(0) {
      note(&mut self.cause, Displacement::GivenUp);
    }
  }

  /// An item settled already hands its answer back with no heartbeat write. Otherwise the
  /// heartbeat write comes BEFORE the take: a write that meets the fence hands the answer back and
  /// takes nothing. Then ONE take settles the claim through the claims' own door, which reads once
  /// whether they were closed since the take; then its `settled` mark is told, or owed to the team
  /// where the cell holds no clone; and where it was told on this member's clone, one poll of the
  /// flush follows under `Emitting`.
  ///
  /// Where the claims were closed, the claim reads the outcome that closed them: the answer is
  /// handed back, and the ledger is told that the team gave the item up, and not that it was
  /// answered.
  fn answer(&mut self, at: usize, answer: G::Answer) -> Result<(), AlreadySettled<G::Answer>> {
    if !self.claims.holds(at) {
      return Err(AlreadySettled::new(answer));
    }
    if self.heartbeat.progress(self.beat).is_err() {
      return Err(AlreadySettled::new(answer));
    }
    let Some(claim) = self.claims.take(at) else {
      return Err(AlreadySettled::new(answer));
    };
    let caught = self.caught.get_mut();
    let Settlement {
      mark, own, after, ..
    } = self.claims.settle_taken(
      at,
      claim,
      answer,
      Outcome::Answered,
      |_| {},
      &self.way.record.tally,
      caught,
    );
    self.after.get_mut().join(after);
    if settled_mark::<G, O, D>(self.way, self.claims, at, mark, caught) {
      let _ = flush_once::<G::Origin, O, D>(self.way, self.heartbeat, self.beat, caught);
    }
    // Empty, and so with nothing allocated: an answer, and an item given up, call for nothing.
    let mut recorded = Vec::new();
    let reply = match own {
      None => {
        self.ledger.handle(Input::Answered(at), &mut recorded);
        Ok(())
      }
      Some(answer) => {
        self.ledger.handle(Input::GivenUp(at), &mut recorded);
        Err(AlreadySettled::new(answer))
      }
    };
    debug_assert!(
      recorded.is_empty(),
      "an answer, and an item given up, are recorded, and call for nothing"
    );
    reply
  }

  /// One step of `emit`: a refusal without a write, one heartbeat write, or one act.
  fn emit_step(
    &mut self,
    cx: &mut Context<'_>,
    emit: &mut Emit<O>,
  ) -> Stepped<Result<(), EmitError<O>>> {
    let at = emit.at;
    let stage = self.ledger.stage();
    match emit.step {
      EmitStep::Begin => {
        if !self.tail
          && !self.claims.holds(at)
          && let Some(output) = emit.output.take()
        {
          return Stepped::Done(Err(if self.ledger.is_answered(at) {
            EmitError::Answered(output)
          } else {
            EmitError::GivenUp(output)
          }));
        }
        if emit.output.is_some()
          && self
            .filed
            .get(at)
            .is_some_and(|filed| is_lane_closed(self.closed, filed.parent().lane_index()))
        {
          if self
            .heartbeat
            .set(self.beat, Activity::Working, stage, true, false)
            .is_err()
          {
            return Stepped::Done(finish_fenced(emit));
          }
          emit.step = EmitStep::GiveUpClosed;
          return Stepped::Go;
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Emitting, stage, true, true)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::Poll;
        Stepped::Go
      }
      EmitStep::Poll => self.poll_emit_act(cx, emit),
      EmitStep::SentWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::Begin;
        Stepped::Done(Ok(()))
      }
      EmitStep::ClosedWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::GiveUpClosed;
        Stepped::Go
      }
      EmitStep::GiveUpClosed => {
        self.give_up::<O>(at, Unanswered::Displaced(Displacement::Undelivered));
        emit.step = EmitStep::Begin;
        Stepped::Done(match emit.output.take() {
          Some(output) => Err(EmitError::Closed(output)),
          None => Ok(()),
        })
      }
      EmitStep::PanickedWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::GiveUpPanicked;
        Stepped::Go
      }
      EmitStep::GiveUpPanicked => {
        self.give_up::<O>(at, Unanswered::Displaced(Displacement::Undelivered));
        emit.step = EmitStep::Begin;
        Stepped::Done(match emit.output.take() {
          Some(output) => Err(EmitError::GivenUp(output)),
          None => Ok(()),
        })
      }
      EmitStep::StopWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        if emit.output.is_none() {
          emit.step = EmitStep::Begin;
          return Stepped::Done(Ok(()));
        }
        emit.step = EmitStep::GiveUpStopping;
        Stepped::Go
      }
      EmitStep::GiveUpStopping => {
        self.give_up::<O>(at, Unanswered::Stopped(Stopping::Aborting));
        emit.step = EmitStep::Begin;
        Stepped::Done(match emit.output.take() {
          Some(output) => Err(EmitError::Stopping(output)),
          None => Ok(()),
        })
      }
      EmitStep::ClosedCellWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          return Stepped::Done(finish_fenced(emit));
        }
        emit.step = EmitStep::GiveUpClosedCell;
        Stepped::Go
      }
      EmitStep::GiveUpClosedCell => {
        let outcome = if self.stop.is_raised() {
          Unanswered::Stopped(Stopping::Aborting)
        } else {
          Unanswered::Displaced(Displacement::Undelivered)
        };
        emit.step = EmitStep::Begin;
        match emit.output.take() {
          Some(output) => {
            self.give_up::<O>(at, outcome);
            Stepped::Done(Err(EmitError::GivenUp(output)))
          }
          None => {
            self.give_up::<O>(at, outcome);
            Stepped::Done(Ok(()))
          }
        }
      }
    }
  }

  /// One step of `request`: an immediate refusal without a write, one heartbeat write, or one act.
  fn request_step(&mut self, cx: &mut Context<'_>, request: &mut dyn RequestDrive) -> Stepped<()> {
    let stage = self.ledger.stage();
    match request.take_step() {
      RequestStep::Begin => {
        if self.heartbeat.is_fenced() || self.stop.is_raised() || self.request.is_closed() {
          request.drop_pending(self.caught.get_mut());
          request.finish_withdrawn();
          return Stepped::Done(());
        }
        if let Err(refusal) = request.probe(self.services) {
          request.drop_pending(self.caught.get_mut());
          request.finish_refused(refusal);
          return Stepped::Done(());
        }
        if self.request_dropped.load(Ordering::Relaxed) || self.request.has_parked() {
          if self.request.has_parked() {
            if self
              .heartbeat
              .set(self.beat, Activity::Requesting, stage, true, false)
              .is_err()
            {
              request.drop_pending(self.caught.get_mut());
              request.finish_withdrawn();
              return Stepped::Done(());
            }
            request.set_step(RequestStep::CleanStale);
            return Stepped::Go;
          }
          self.request_dropped.store(false, Ordering::Relaxed);
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Requesting, stage, true, true)
          .is_err()
        {
          request.drop_pending(self.caught.get_mut());
          request.finish_withdrawn();
          return Stepped::Done(());
        }
        request.set_step(RequestStep::StartReserve);
        Stepped::Go
      }
      RequestStep::CleanStale => {
        self.request_dropped.store(false, Ordering::Relaxed);
        if evict_request_cell(self.request, self.caught.get_mut()) {
          request.set_step(RequestStep::CleanStaleWrite);
        } else {
          request.set_step(RequestStep::StopWrite);
        }
        Stepped::Go
      }
      RequestStep::CleanStaleWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
          || self.stop.is_raised()
          || self.request.is_closed()
        {
          request.set_step(RequestStep::StopDrop);
          return Stepped::Go;
        }
        request.set_step(RequestStep::StartReserveWrite);
        Stepped::Go
      }
      RequestStep::StartReserveWrite => {
        if self.stop.is_raised() || self.request.is_closed() {
          request.set_step(RequestStep::StopWrite);
          return Stepped::Go;
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Requesting, stage, true, true)
          .is_err()
        {
          request.set_step(RequestStep::StopWrite);
          return Stepped::Go;
        }
        request.set_step(RequestStep::StartReserve);
        Stepped::Go
      }
      RequestStep::StartReserve => self.start_request_reserve(cx, request, stage),
      RequestStep::ReserveWrite => {
        if self.stop.is_raised() {
          let _ = self
            .heartbeat
            .set(self.beat, Activity::Requesting, stage, true, false);
          request.set_step(RequestStep::StopTake);
          return Stepped::Go;
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Requesting, stage, true, true)
          .is_err()
        {
          request.set_step(RequestStep::StopTake);
          return Stepped::Go;
        }
        request.set_step(RequestStep::PollReserve);
        Stepped::Go
      }
      RequestStep::PollReserve => self.poll_request_reserve(cx, request, stage),
      RequestStep::ReplyWrite => {
        if self.stop.is_raised() {
          let _ = self
            .heartbeat
            .set(self.beat, Activity::Requesting, stage, true, false);
          request.set_step(RequestStep::StopTake);
          return Stepped::Go;
        }
        if self
          .heartbeat
          .set(self.beat, Activity::Requesting, stage, true, true)
          .is_err()
        {
          request.set_step(RequestStep::StopTake);
          return Stepped::Go;
        }
        request.set_step(RequestStep::PollReply);
        Stepped::Go
      }
      RequestStep::PollReply => self.poll_request_reply(cx, request, stage),
      RequestStep::AnsweredWrite => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          request.drop_pending(self.caught.get_mut());
          request.finish_withdrawn();
        }
        Stepped::Done(())
      }
      RequestStep::StopTake => {
        match self.request.take() {
          Taken::Held((ParkedRequest::Reserve(reserve), waker)) => {
            reserve.release(self.caught.get_mut());
            let_go(waker, CallbackKind::Waker, self.caught.get_mut());
          }
          Taken::Held((ParkedRequest::Reply(reply), waker)) => {
            let_go(waker, CallbackKind::Waker, self.caught.get_mut());
            request.stash_reply(reply);
          }
          Taken::Nothing | Taken::Closed => {}
        }
        request.set_step(RequestStep::StopWrite);
        Stepped::Go
      }
      RequestStep::StopWrite => {
        let _ = self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false);
        request.set_step(RequestStep::StopDrop);
        Stepped::Go
      }
      RequestStep::StopDrop => {
        request.drop_pending(self.caught.get_mut());
        request.finish_withdrawn();
        Stepped::Done(())
      }
      RequestStep::RefusedWrite(refusal) => {
        if self
          .heartbeat
          .set(self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          request.set_step(RequestStep::StopDrop);
        } else {
          request.set_step(RequestStep::RefusedDrop(refusal));
        }
        Stepped::Go
      }
      RequestStep::RefusedDrop(refusal) => {
        request.drop_pending(self.caught.get_mut());
        request.finish_refused(refusal);
        Stepped::Done(())
      }
    }
  }
}
