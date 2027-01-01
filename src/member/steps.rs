//! The stepped loop shared by OS threads, runtime tasks, and the simulator.

use core::{
  fmt, mem,
  task::{Context, Poll, Waker},
};

use hybrid_array::Array;

use super::{
  asking::{
    Ask, BuildEnd, CallEnd, End, FinishEnd, Lending, NO_LANE, Outbox, TAKES_PER_POLL, TailLending,
    UNFILLED_RECEIVER,
  },
  doors::MemberDoors,
  hands::{Ended, Hands, Lent, Ran, Unsealed},
  way::DoorState,
};
use crate::{
  Activity, CallbackKind, Claim, Defect, Downstream, Fault, Member, Stopping,
  catch::Caught,
  cell::{Looked, Took},
  driver::Words,
  fact::{Fact, Stage},
  heartbeat::{Beat, Heartbeat},
  intake::Intake,
  supervisor::MemberKind,
  sync::{Arc, AtomicBool, Ordering},
};

/// Which step of [`Loop`] runs next.
pub(super) enum Phase {
  Build,
  Building,
  BuildWrite(BuildEnd),
  BuildFact(BuildEnd),
  EnlistWrite,
  EnlistPoll,
  TakeWrite,
  TakePoll,
  /// The take brought a stream with no item to work: its state is dropped, or it rests again.
  StateWrite,
  Lend,
  WorkingWrite,
  Begin,
  Before,
  CallBegin,
  Calling,
  CallEnd,
  Conclude,
  After,
  FinishBegin,
  Finishing,
  FinishEnd,
  /// The end of a turn, or of a take, in a stream; or of a `finish`. `flush`: a call came, so its
  /// flush follows.
  Boundary {
    flush: bool,
  },
  DroppingState,
  ReportWrite(Unsealed),
  ReportSend(Unsealed),
  FlushWrite,
  FlushPoll,
  EndWrite,
  EndDrop,
  EndDropping,
  EndIdle,
  ExitedFact,
  LetGo,
  LetGoDropping,
  LastFact,
  Ended,
}

/// A member's loop, as a machine of steps: shared by a member's thread, a member's task, and the
/// single-threaded team simulator.
///
/// Each call of [`step`](Self::step) makes one write of the heartbeat, or one act, and answers
/// what it asks of its runner through [`Ask`]. Every write comes before the act behind it, and a
/// write that meets the fence's mark moves to letting go. Between two parks the machine holds
/// nothing of the team's outside its cells.
pub(crate) struct Loop<N: Intake, D, O> {
  member: Member,
  pub(super) kind: MemberKind,
  pub(super) words: Arc<Words>,
  beat: Beat,
  waker: Waker,
  pub(super) intake: N,
  hands: Option<Hands<N::Item, N::Claim, D, O>>,
  /// The lanes that the downstream closed to this generation, by the index of the caller's
  /// vocabulary.
  closed: Array<bool, N::Lanes>,
  vacated: AtomicBool,
  dropped: AtomicBool,
  request_dropped: AtomicBool,
  state_built: bool,
  aborting: bool,
  lost: bool,
  crashing: bool,
  /// Whether its claims read closed as it let go: its supervisor reclaimed it.
  reclaimed: bool,
  turns: u64,
  items: u64,
  takes_this_poll: usize,
  ended: Option<Ended<<N::Claim as Claim>::Fault>>,
  stated_end: Option<Fact>,
  pub(super) phase: Phase,
}

/// Drains caught panics and defects from `hands` into `out`.
fn drain_hands<I, G: Claim, D: Downstream<G::Origin, O>, O>(
  hands: &mut Hands<I, G, D, O>,
  out: &mut Outbox,
) where
  G::Fault: fmt::Display,
{
  out.caught.append(&mut hands.caught());
  out.defects.append(&mut hands.defects());
}

impl<N: Intake, D: Downstream<<N::Claim as Claim>::Origin, O>, O> Loop<N, D, O>
where
  <N::Claim as Claim>::Fault: fmt::Display,
{
  /// A generation's loop, over the intake that `seed` makes, ready to ask its runner to build the
  /// body's state.
  pub(crate) fn new(
    member: Member,
    kind: MemberKind,
    words: Arc<Words>,
    waker: Waker,
    seed: N::Seed,
    hands: Hands<N::Item, N::Claim, D, O>,
  ) -> Self {
    Self {
      member,
      kind,
      words,
      beat: Beat::new(),
      waker,
      intake: N::new(seed),
      hands: Some(hands),
      closed: Array::default(),
      vacated: AtomicBool::new(false),
      dropped: AtomicBool::new(false),
      request_dropped: AtomicBool::new(false),
      state_built: false,
      aborting: false,
      lost: false,
      crashing: false,
      reclaimed: false,
      turns: 0,
      items: 0,
      takes_this_poll: 0,
      ended: None,
      stated_end: None,
      phase: Phase::Build,
    }
  }

  /// Makes one step of the loop, appending any facts (`Built`, `Recovered`), caught panics, and
  /// defects to `out`, and answers what the machine asks of its runner.
  pub(crate) fn step(&mut self, out: &mut Outbox) -> Ask {
    let phase = mem::replace(&mut self.phase, Phase::Ended);
    match phase {
      Phase::Build => {
        self.phase = Phase::Building;
        Ask::Build
      }
      Phase::Building => {
        debug_assert!(false, "runner must report `built` before stepping again");
        self.phase = Phase::Building;
        Ask::Build
      }
      Phase::BuildWrite(built) => {
        let fenced = self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Idle, None, false, false)
          .is_err();
        // A build that failed has no state to let go of, and its answer decides whether its member
        // is built again: it is stated, however late it comes.
        self.phase = if fenced && matches!(built, BuildEnd::Built) {
          Phase::LetGo
        } else {
          Phase::BuildFact(built)
        };
        Ask::Go
      }
      Phase::BuildFact(built) => match built {
        BuildEnd::Built => {
          out.facts.push(Fact::Built(self.member));
          self.takes_this_poll = 0;
          self.phase = Phase::EnlistWrite;
          Ask::Yield
        }
        BuildEnd::Unbuilt(reason) => {
          self.hands = None;
          self.phase = Phase::Ended;
          Ask::End(End::Stated(Fact::Unbuilt(self.member, Ok(reason))))
        }
        BuildEnd::Panicked(reason) => {
          self.hands = None;
          self.phase = Phase::Ended;
          Ask::End(End::Stated(Fact::Unbuilt(self.member, Err(reason))))
        }
      },
      Phase::EnlistWrite => self.write(Activity::Idle, None, false, false, Phase::EnlistPoll),
      Phase::EnlistPoll => {
        let Some(hands) = self.hands.as_ref() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        match hands.shares.downstream.look(&self.waker, &mut out.caught) {
          Ok(Looked::Filled) => {
            self.vacated.store(false, Ordering::Relaxed);
            self.phase = Phase::TakeWrite;
            Ask::Go
          }
          Ok(Looked::Closed) => {
            self.phase = Phase::LetGo;
            Ask::Go
          }
          Ok(Looked::Empty) => {
            if self.words.stop().is_raised() {
              self.aborting = true;
              self.phase = Phase::EndWrite;
              Ask::Go
            } else {
              self.takes_this_poll = 0;
              self.phase = Phase::EnlistWrite;
              Ask::Park
            }
          }
          Err(payload) => {
            if let Some(payload) = payload.into_inner() {
              out.caught.push(Caught::new(CallbackKind::Waker, payload));
            }
            self.phase = Phase::LetGo;
            Ask::Go
          }
        }
      }
      Phase::TakeWrite => {
        if self.words.stop().is_raised() {
          self.aborting = true;
          self.phase = Phase::EndWrite;
          return Ask::Go;
        }
        if self.vacated.load(Ordering::Relaxed) {
          self.phase = Phase::EnlistWrite;
          return Ask::Go;
        }
        if self.takes_this_poll >= TAKES_PER_POLL {
          self.takes_this_poll = 0;
          self.phase = Phase::TakeWrite;
          return Ask::Yield;
        }
        self.write(Activity::Idle, None, false, false, Phase::TakePoll)
      }
      Phase::TakePoll => {
        let polled = self
          .intake
          .poll_take(&mut Context::from_waker(&self.waker), &mut out.caught);
        match polled {
          Poll::Ready(Took::Work) => {
            self.takes_this_poll = self.takes_this_poll.saturating_add(1);
            self.phase = Phase::Lend;
            Ask::Go
          }
          Poll::Ready(Took::State) => {
            self.takes_this_poll = self.takes_this_poll.saturating_add(1);
            self.phase = Phase::StateWrite;
            Ask::Go
          }
          Poll::Ready(Took::Finish) => {
            self.takes_this_poll = self.takes_this_poll.saturating_add(1);
            // An aborting stop gives no hook: the state goes as a closed stream's does, and the next
            // take reads the stop. Such a stop ends the input before it signals the members, so the
            // take may have found the end while this member's own word is still to come: the team's
            // record says so by then.
            let ends_early = self.words.stop().is_raised()
              || self
                .hands
                .as_ref()
                .is_some_and(|hands| hands.shares.record.is_ended_early());
            self.phase = if ends_early {
              Phase::StateWrite
            } else {
              Phase::FinishBegin
            };
            Ask::Go
          }
          Poll::Ready(Took::Yield) => {
            self.takes_this_poll = 0;
            self.phase = Phase::TakeWrite;
            Ask::Yield
          }
          Poll::Ready(Took::Ended) => {
            self.aborting = false;
            self.phase = Phase::EndWrite;
            Ask::Go
          }
          Poll::Ready(Took::Closed) => {
            self.phase = Phase::LetGo;
            Ask::Go
          }
          Poll::Ready(Took::Unfilled) => {
            out.defects.push(Defect::new(UNFILLED_RECEIVER));
            self.crashing = true;
            self.phase = Phase::LetGo;
            Ask::Go
          }
          Poll::Ready(Took::Defect) => {
            out.defects.push(Defect::new(NO_LANE));
            self.crashing = true;
            self.phase = Phase::LetGo;
            Ask::Go
          }
          Poll::Pending => {
            if self.words.stop().is_raised() {
              self.aborting = true;
              self.phase = Phase::EndWrite;
              Ask::Go
            } else {
              self.takes_this_poll = 0;
              self.phase = Phase::TakeWrite;
              Ask::Park
            }
          }
        }
      }
      Phase::StateWrite => self.write(
        Activity::Working,
        None,
        false,
        false,
        Phase::Boundary { flush: false },
      ),
      Phase::Lend => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let intake = &mut self.intake;
        let lent = hands.lend(|into| intake.open(into));
        drain_hands(hands, out);
        self.phase = match lent {
          Lent::Turn => Phase::WorkingWrite,
          Lent::Nothing => Phase::TakeWrite,
          Lent::Closed => Phase::LetGo,
        };
        Ask::Go
      }
      Phase::WorkingWrite => {
        if self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Working, None, false, false)
          .is_err()
        {
          self.phase = Phase::LetGo;
        } else {
          self.turns = self.turns.saturating_add(1);
          self.words.store_turns(self.turns);
          if let Some(hands) = self.hands.as_ref() {
            let lent = u64::try_from(hands.places.len()).unwrap_or(u64::MAX);
            self.items = self.items.saturating_add(lent);
            self.words.store_items(self.items);
          }
          self.phase = Phase::Begin;
        }
        Ask::Go
      }
      Phase::Begin => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        hands.begin();
        drain_hands(hands, out);
        self.phase = Phase::Before;
        Ask::Go
      }
      Phase::Before => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let ran = hands.run(self.words.heartbeat(), &self.beat);
        drain_hands(hands, out);
        match ran {
          Ran::More => {
            self.phase = Phase::Before;
            Ask::Go
          }
          Ran::Call
            if N::STREAMS
              && hands.stage() != Stage::Prepare
              && self.intake.stream(&mut out.caught).is_none() =>
          {
            // The stream's state could not be made: the body is not called, and its item reads so.
            // A `prepare` has no state of its item's stream, and asks for none.
            hands.unopened();
            drain_hands(hands, out);
            self.lost = false;
            self.phase = Phase::After;
            Ask::Go
          }
          Ran::Call => {
            self.lost = false;
            self.phase = Phase::CallBegin;
            Ask::Go
          }
          Ran::Done => {
            self.phase = if N::STREAMS {
              Phase::Boundary { flush: false }
            } else {
              Phase::TakeWrite
            };
            Ask::Go
          }
          ran => self.after(ran, out),
        }
      }
      Phase::CallBegin => {
        let stage = self.stage();
        if self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Working, stage, true, false)
          .is_err()
        {
          self.phase = Phase::LetGo;
          Ask::Go
        } else {
          self.phase = Phase::Calling;
          Ask::Call
        }
      }
      Phase::Calling => {
        debug_assert!(false, "runner must report `called` before stepping again");
        self.phase = Phase::Calling;
        Ask::Call
      }
      Phase::CallEnd => {
        let stage = self.stage().filter(|_| self.lost);
        self.write(Activity::Working, stage, false, false, Phase::Conclude)
      }
      Phase::Conclude => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let Some(ended) = self.ended.take() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        hands.conclude(ended);
        drain_hands(hands, out);
        self.phase = Phase::After;
        Ask::Go
      }
      Phase::After => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let ran = hands.run(self.words.heartbeat(), &self.beat);
        drain_hands(hands, out);
        self.after(ran, out)
      }
      Phase::FinishBegin => {
        if self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Working, None, true, false)
          .is_err()
        {
          self.phase = Phase::LetGo;
          Ask::Go
        } else {
          self.words.count_hook();
          self.phase = Phase::Finishing;
          Ask::Finish
        }
      }
      Phase::Finishing => {
        debug_assert!(
          false,
          "runner must report `finish_ended` before stepping again"
        );
        self.phase = Phase::Finishing;
        Ask::Finish
      }
      Phase::FinishEnd => {
        let then = if self.lost {
          Phase::After
        } else {
          Phase::Boundary { flush: true }
        };
        let ask = self.write(Activity::Working, None, false, false, then);
        // A `finish` that came back to the fence is counted by nobody.
        if matches!(self.phase, Phase::Boundary { .. })
          && let Some(hands) = self.hands.as_ref()
        {
          hands.shares.record.finished.add();
        }
        ask
      }
      Phase::Boundary { flush } => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        {
          let (cause, mut acts) = hands.finish(self.words.heartbeat(), &self.beat);
          self.intake.boundary(cause, &mut acts);
        }
        drain_hands(hands, out);
        self.phase = if flush {
          Phase::FlushWrite
        } else {
          Phase::TakeWrite
        };
        Ask::Go
      }
      Phase::DroppingState => {
        debug_assert!(
          false,
          "runner must report `state_dropped` before stepping again"
        );
        self.phase = Phase::DroppingState;
        Ask::DropState
      }
      Phase::ReportWrite(unsealed) => {
        if self
          .words
          .heartbeat()
          .set(&self.beat, Activity::Idle, None, false, false)
          .is_err()
        {
          // The fact is never sealed: an explanation is spent only where it is told.
          self.phase = Phase::LetGo;
        } else {
          self.phase = Phase::ReportSend(unsealed);
        }
        Ask::Go
      }
      Phase::ReportSend(unsealed) => {
        self.stated_end = Some(unsealed.seal());
        self.phase = Phase::After;
        Ask::Go
      }
      Phase::FlushWrite => self.write(Activity::Emitting, None, false, false, Phase::FlushPoll),
      Phase::FlushPoll => {
        let Some(hands) = self.hands.as_mut() else {
          self.phase = Phase::LetGo;
          return Ask::Go;
        };
        let polled = hands.poll_flush(&mut Context::from_waker(&self.waker));
        drain_hands(hands, out);
        match polled {
          Poll::Ready(()) => {
            self.phase = Phase::TakeWrite;
            Ask::Go
          }
          Poll::Pending => {
            if self.words.stop().is_raised() {
              self.aborting = true;
              self.phase = Phase::EndWrite;
              Ask::Go
            } else {
              self.takes_this_poll = 0;
              self.phase = Phase::FlushWrite;
              Ask::Park
            }
          }
        }
      }
      Phase::EndWrite => self.write(Activity::Working, None, false, false, Phase::EndDrop),
      Phase::EndDrop => {
        self.intake.let_go(&mut out.caught);
        self.phase = Phase::EndDropping;
        Ask::DropState
      }
      Phase::EndDropping => {
        debug_assert!(
          false,
          "runner must report `state_dropped` before stepping again"
        );
        self.phase = Phase::EndDropping;
        Ask::DropState
      }
      Phase::EndIdle => self.write(Activity::Idle, None, false, false, Phase::ExitedFact),
      Phase::ExitedFact => {
        let stopping = if self.aborting {
          Stopping::Aborting
        } else {
          Stopping::Graceful
        };
        self.hands = None;
        self.phase = Phase::Ended;
        Ask::End(End::Stated(Fact::Exited {
          member: self.member,
          stopping,
        }))
      }
      Phase::LetGo => {
        self.let_go(out);
        if self.state_built {
          self.phase = Phase::LetGoDropping;
          Ask::DropState
        } else {
          self.phase = Phase::LastFact;
          Ask::Go
        }
      }
      Phase::LetGoDropping => {
        debug_assert!(
          false,
          "runner must report `state_dropped` before stepping again"
        );
        self.phase = Phase::LetGoDropping;
        Ask::DropState
      }
      Phase::LastFact => {
        let end = if self.crashing {
          End::Crash
        } else if self.words.heartbeat().is_fenced() {
          match self.kind {
            MemberKind::Thread => End::Stated(Fact::Late(self.member)),
            MemberKind::Task => End::Stated(Fact::Crashed(self.member)),
          }
        } else if self.reclaimed {
          End::Quiet
        } else {
          // Its cells were closed under it, and its claims were not: a clone could not be made for
          // it, at a stop or not, and its supervisor still counts it.
          End::Crash
        };
        self.phase = Phase::Ended;
        Ask::End(end)
      }
      Phase::Ended => {
        self.phase = Phase::Ended;
        Ask::End(End::Quiet)
      }
    }
  }

  /// The generation's heartbeat, read before starting or repolling a build.
  pub(crate) fn heartbeat(&self) -> &Heartbeat {
    self.words.heartbeat()
  }

  /// Moves directly to letting go when a build observed the fence before completing.
  pub(crate) fn build_fenced(&mut self) {
    self.phase = Phase::LetGo;
  }

  /// Reports how the runner's build ended after [`Ask::Build`].
  pub(crate) fn built(&mut self, built: BuildEnd) {
    if matches!(built, BuildEnd::Built) {
      self.state_built = true;
    }
    self.phase = Phase::BuildWrite(built);
  }

  /// Lends a `finish` its stream's state and its doors, after [`Ask::Finish`]. It has no items.
  pub(crate) fn lend_tail(&mut self) -> Option<TailLending<'_, N::Stream, N::Claim, D>> {
    let hands = self.hands.as_mut()?;
    let finishing = self.intake.finishing();
    debug_assert!(
      finishing.is_some(),
      "a take that owes a `finish` has a state, and an item that was worked"
    );
    let (stream, filed) = finishing?;
    let state = DoorState {
      heartbeat: self.words.heartbeat(),
      beat: &self.beat,
      stop: self.words.stop(),
      closed: self.closed.as_mut_slice(),
      vacated: &self.vacated,
      dropped: &self.dropped,
      request: &hands.shares.request,
      services: &hands.shares.services,
      request_dropped: &self.request_dropped,
    };
    Some(TailLending {
      stream,
      doors: MemberDoors::new(
        &mut hands.ledger,
        &hands.shares.claims,
        hands.shares.way(self.member),
        core::slice::from_ref(filed),
        state,
      )
      .of_a_tail(),
      caught: &mut hands.caught,
    })
  }

  /// Reports how the body's `finish` ended after [`Ask::Finish`].
  pub(crate) fn finish_ended(&mut self, ended: FinishEnd) {
    self.phase = match ended {
      FinishEnd::Fenced => Phase::LetGo,
      FinishEnd::Returned => Phase::FinishEnd,
      FinishEnd::Panicked(payload) => {
        self.lost = true;
        if let Some(hands) = self.hands.as_mut() {
          hands.finish_panicked(payload);
        }
        Phase::FinishEnd
      }
    };
  }

  /// Lends the turn's items and doors for one call into the body, after [`Ask::Call`].
  pub(crate) fn lend(&mut self) -> Option<Lending<'_, N, D>> {
    let hands = self.hands.as_mut()?;
    let (stage, last) = (hands.stage(), hands.is_last());
    let state = DoorState {
      heartbeat: self.words.heartbeat(),
      beat: &self.beat,
      stop: self.words.stop(),
      closed: self.closed.as_mut_slice(),
      vacated: &self.vacated,
      dropped: &self.dropped,
      request: &hands.shares.request,
      services: &hands.shares.services,
      request_dropped: &self.request_dropped,
    };
    Some(Lending {
      items: hands.items.as_slice(),
      intake: &mut self.intake,
      stage,
      last,
      doors: MemberDoors::new(
        &mut hands.ledger,
        &hands.shares.claims,
        hands.shares.way(self.member),
        &hands.filed,
        state,
      ),
      caught: &mut hands.caught,
      after: &mut hands.after,
      cause: &mut hands.cause,
    })
  }

  /// Reports how the body's call ended after [`Ask::Call`].
  pub(crate) fn called(&mut self, ended: CallEnd<<N::Claim as Claim>::Fault, N::Made>) {
    match ended {
      CallEnd::Fenced => self.phase = Phase::LetGo,
      CallEnd::Made(made) => {
        // It rests in the intake from here on: nothing of it is in this frame.
        let whole = self.intake.keep(made);
        self.lost = false;
        self.ended = Some(Ended::Made { whole });
        self.phase = Phase::CallEnd;
      }
      CallEnd::Ended(ended) => {
        self.lost = match &ended {
          Ended::Panicked(_) => true,
          Ended::Returned(returned) => matches!(returned.get(), Some(Err(Fault::Fatal(_)))),
          Ended::Made { .. } => false,
        };
        self.ended = Some(ended);
        self.phase = Phase::CallEnd;
      }
    }
  }

  /// Reports that the runner has dropped the body's state after [`Ask::DropState`].
  pub(crate) fn state_dropped(&mut self) {
    self.state_built = false;
    self.phase = match self.phase {
      Phase::DroppingState => Phase::After,
      Phase::EndDropping => Phase::EndIdle,
      Phase::LetGoDropping => Phase::LastFact,
      _ => Phase::LastFact,
    };
  }

  /// Lets go of what the machine holds: any batch taken and not yet lent goes through the hands'
  /// lend; what the turn's settles left goes to the team; every stream's state goes; then caught
  /// panics and defects are drained into `out`, and the hands go. Also called by a runner after an
  /// unexpected panic outside its catch before dropping the body's state.
  pub(crate) fn let_go(&mut self, out: &mut Outbox) {
    if let Some(hands) = self.hands.as_mut() {
      if self.intake.holds() {
        let intake = &mut self.intake;
        let _ = hands.lend(|into| intake.open(into));
      }
      hands.leave();
      drain_hands(hands, out);
      self.reclaimed = hands.shares.claims.is_closed();
    }
    self.intake.let_go(&mut out.caught);
    self.ended = None;
    self.stated_end = None;
    self.hands = None;
  }

  /// The stage of the turn in hand, as its heartbeat names it.
  fn stage(&self) -> Option<Stage> {
    self.hands.as_ref().map(Hands::stage)
  }

  /// Writes the heartbeat before moving to `then`; a write that meets the fence moves to letting
  /// go.
  fn write(
    &mut self,
    activity: Activity,
    stage: Option<Stage>,
    call: bool,
    door: bool,
    then: Phase,
  ) -> Ask {
    if self
      .words
      .heartbeat()
      .set(&self.beat, activity, stage, call, door)
      .is_err()
    {
      self.phase = Phase::LetGo;
    } else {
      self.phase = then;
    }
    Ask::Go
  }

  /// Handles what `hands.run` answered after a call, or where no call came.
  fn after(&mut self, ran: Ran, out: &mut Outbox) -> Ask {
    match ran {
      Ran::More => {
        self.phase = Phase::After;
        Ask::Go
      }
      Ran::Call => {
        debug_assert!(false, "no second call comes in one turn");
        self.phase = Phase::LetGo;
        Ask::Go
      }
      Ran::DropState => {
        if N::STREAMS
          && let Some(hands) = self.hands.as_mut()
        {
          // The stream in hand is not interrupted: the reclaim, which a loss ends in, tells the
          // table whose state was lost.
          let _ = hands.finish(self.words.heartbeat(), &self.beat);
          drain_hands(hands, out);
        }
        self.intake.let_go(&mut out.caught);
        self.phase = Phase::DroppingState;
        Ask::DropState
      }
      Ran::Rest { prepared } => {
        // Out of the claims, and into the window: nothing stands between the two, no phase, no
        // await and no code of a caller's.
        if let Some(hands) = self.hands.as_mut() {
          if let Some(kept) = hands.requeue() {
            let mut acts = hands.acts(self.words.heartbeat(), &self.beat);
            self.intake.rest(kept, prepared, &mut acts);
          }
          drain_hands(hands, out);
        }
        self.phase = Phase::After;
        Ask::Go
      }
      Ran::Report(unsealed) => {
        if self.lost {
          self.phase = Phase::ReportWrite(unsealed);
          Ask::Go
        } else {
          out.facts.push(unsealed.seal());
          self.takes_this_poll = 0;
          self.phase = Phase::After;
          Ask::Yield
        }
      }
      Ran::Exit => {
        self.hands = None;
        self.phase = Phase::Ended;
        match self.stated_end.take() {
          Some(fact) => Ask::End(End::Stated(fact)),
          None => Ask::End(End::Crash),
        }
      }
      Ran::Done => {
        if let Some(hands) = self.hands.as_mut()
          && let Some(filed) = hands.worked.take()
        {
          self.intake.worked(filed, &mut out.caught);
        }
        self.phase = if N::STREAMS {
          Phase::Boundary { flush: true }
        } else {
          Phase::FlushWrite
        };
        Ask::Go
      }
      Ran::Fenced => {
        self.phase = Phase::LetGo;
        Ask::Go
      }
    }
  }

  #[cfg(test)]
  pub(crate) const fn turns(&self) -> u64 {
    self.turns
  }

  #[cfg(test)]
  pub(crate) const fn beat(&self) -> &Beat {
    &self.beat
  }

  /// Whether the next step calls into code that is not the crate's own.
  #[cfg(test)]
  pub(crate) const fn at_a_stop(&self) -> bool {
    matches!(
      self.phase,
      Phase::Build
        | Phase::Building
        | Phase::Begin
        | Phase::Before
        | Phase::Calling
        | Phase::Finishing
        | Phase::After
        | Phase::Boundary { .. }
        | Phase::DroppingState
        | Phase::FlushPoll
        | Phase::EndDrop
        | Phase::EndDropping
        | Phase::LetGo
        | Phase::LetGoDropping
    )
  }

  /// Whether the next step is lending what a take brought.
  #[cfg(test)]
  pub(crate) const fn is_at_lend(&self) -> bool {
    matches!(self.phase, Phase::Lend)
  }

  /// Whether the next step is running the hands before the call.
  #[cfg(test)]
  pub(crate) const fn is_at_before(&self) -> bool {
    matches!(self.phase, Phase::Before)
  }

  /// Whether the next step is running the hands after the call.
  #[cfg(test)]
  pub(crate) const fn is_at_after(&self) -> bool {
    matches!(self.phase, Phase::After)
  }

  /// Whether the next step is writing `Idle` before reporting a loss.
  #[cfg(test)]
  pub(crate) const fn is_at_report_write(&self) -> bool {
    matches!(self.phase, Phase::ReportWrite(_))
  }

  /// Whether the next step is sealing and reporting a loss, after its `Idle` write.
  #[cfg(test)]
  pub(crate) const fn is_at_report_send(&self) -> bool {
    matches!(self.phase, Phase::ReportSend(_))
  }

  /// Whether the machine is parked in its wait for work (resume phase is `TakeWrite`).
  #[cfg(test)]
  pub(crate) const fn is_waiting_for_work(&self) -> bool {
    matches!(self.phase, Phase::TakeWrite)
  }

  /// Whether the machine just asked `DropState` while letting go.
  #[cfg(test)]
  pub(crate) const fn is_letting_go(&self) -> bool {
    matches!(self.phase, Phase::LetGoDropping)
  }

  /// Drains caught panics and defects from the hands into `out` after a test's step inside a call.
  #[cfg(test)]
  pub(crate) fn drain_caught(&mut self, out: &mut Outbox) {
    if let Some(hands) = self.hands.as_mut() {
      drain_hands(hands, out);
    }
  }

  /// The member's intake.
  #[cfg(test)]
  pub(crate) const fn intake(&self) -> &N {
    &self.intake
  }

  /// Whether the next step of this loop is `Phase::Boundary`.
  #[cfg(test)]
  pub(crate) const fn is_at_boundary(&self) -> bool {
    matches!(self.phase, Phase::Boundary { .. })
  }

  /// The first item currently lent to the hands, if any.
  #[cfg(test)]
  pub(crate) fn first_item(&self) -> Option<&N::Item> {
    self.hands.as_ref().and_then(|hands| hands.items.first())
  }

  /// How many late-lend claims currently wait in `Hands::after` for this member's boundary.
  #[cfg(test)]
  pub(crate) fn after_handed(&self) -> usize {
    self.hands.as_ref().map_or(0, |hands| hands.after.handed)
  }

  /// Lets go when a test cancels a task while parked, answering the end its untold guard sends.
  #[cfg(test)]
  pub(crate) fn cancel_task(&mut self, out: &mut Outbox) -> End {
    self.let_go(out);
    self.state_built = false;
    self.phase = Phase::Ended;
    if self.words.heartbeat().is_fenced() {
      End::Stated(Fact::Crashed(self.member))
    } else {
      End::Quiet
    }
  }
}
