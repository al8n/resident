//! A generation's reach from the supervisor's driver, and who finishes its acts.

use core::{convert::Infallible, marker::PhantomData, panic::AssertUnwindSafe, task::Waker};
use std::panic::catch_unwind;

use super::letting::{Letting, UNSERVED_CLAIMS};
#[cfg(all(test, not(loom)))]
use super::tests;
use crate::{
  CallbackKind, Claim, Downstream, Member, Outcome, Reassignment, Unanswered,
  acts::{self, Acts, work_off},
  after::{After, Spent},
  catch::{Caught, let_go, wake_caught},
  cell::{DownstreamCell, LateMarks, Owed},
  claim::{Claims, LateLends},
  flusher::FlusherCell,
  heartbeat::{Heartbeat, Reading, RunWord, Sample, Standing},
  park::MemberWaker,
  record::Record,
  requests::{GenRequestCell, RequestCell},
  stop::StopSignal,
  sync::{Arc, AtomicU64, Ordering},
  ways::Ways,
};

/// What one sample read of one member: what the supervisor is told, and whether its downstream
/// cell read vacated, which the driver's sample fills again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Sampled {
  pub(crate) sample: Sample,
  pub(crate) vacated: bool,
  /// The downstream cell read vacated, and may be refilled now: no mark that its generation owed
  /// the team's late marks waits there undrained.
  pub(crate) refill: bool,
}

/// A sample's one reading of `member`, whose count of turns is `turns`, in this order: its
/// `heartbeat`; its `run` word; its cells' words — its `downstream` cell's (read with whether it
/// is vacated and whether `late` marks were drained since its generation last owed them a mark, in
/// one hold of its lock) and its `request` cell's parked-reserve word; its heartbeat again; and
/// what its `claims` hold. It answers the second reading of the heartbeat, and a door's wait as
/// parked only where either cell read a parked wait between two EQUAL readings of the heartbeat: a
/// write between the two says that the member moved, and a wait it parked before that write may be
/// gone.
#[allow(
  clippy::too_many_arguments,
  reason = "one reading of a member's shared words and cells"
)]
pub(crate) fn sample<D, Origin, G: Claim, Res, Rep>(
  member: Member,
  heartbeat: &Heartbeat,
  run: &RunWord,
  downstream: &DownstreamCell<D, Origin>,
  request: &RequestCell<Res, Rep>,
  late: &LateMarks<Origin>,
  claims: &Claims<G>,
  turns: u64,
) -> Sampled {
  let before = heartbeat.read();
  let run = run.read();
  #[cfg(all(test, not(loom)))]
  tests::before_the_cells();
  let word = downstream.word(late);
  let request_parked = request.is_parked();
  let after = heartbeat.read();
  Sampled {
    sample: Sample {
      member,
      heartbeat: after,
      run,
      parked: (word.parked || request_parked) && before == after,
      turns,
      in_hand: claims.in_hand(),
    },
    vacated: word.vacated,
    refill: word.refill,
  }
}

/// A generation's words that its member and its driver share, in ONE allocation: its heartbeat,
/// its stop signal, and its turn, item and hook counts. Its waker, which holds its run word, is the
/// generation's one other allocation of a fixed size: a clone of it may wait in a line or a cell
/// after the generation, and it holds nothing else. The stop signal's list of a body's waits
/// allocates apart, at a body's first wait, and holds those waits' wakers alone.
pub(crate) struct Words {
  heartbeat: Heartbeat,
  stop: StopSignal,
  turns: AtomicU64,
  items: AtomicU64,
  hooks: AtomicU64,
}

impl Words {
  /// The words of a generation that `member` wakes: a build's heartbeat, a stop not raised, and
  /// zero turns, items and hooks.
  pub(crate) fn new(member: Waker) -> Self {
    Self {
      heartbeat: Heartbeat::new(),
      stop: StopSignal::new(member),
      turns: AtomicU64::new(0),
      items: AtomicU64::new(0),
      hooks: AtomicU64::new(0),
    }
  }

  pub(crate) const fn heartbeat(&self) -> &Heartbeat {
    &self.heartbeat
  }

  pub(crate) const fn stop(&self) -> &StopSignal {
    &self.stop
  }

  /// How many turns this generation has begun, as last written by its member.
  pub(crate) fn turns(&self) -> u64 {
    self.turns.load(Ordering::Relaxed)
  }

  /// How many items this generation has taken into its turns, as last written by its member.
  pub(crate) fn items(&self) -> u64 {
    self.items.load(Ordering::Relaxed)
  }

  /// How many turns this generation has begun, and how many `finish`es: whatever its working time is
  /// measured for, each from its own start.
  pub(crate) fn works(&self) -> u64 {
    let hooks = self.hooks.load(Ordering::Relaxed);
    self.turns().saturating_add(hooks)
  }

  /// One `finish` more has begun, as its single member writer says.
  pub(crate) fn count_hook(&self) {
    self.hooks.fetch_add(1, Ordering::Relaxed);
  }

  /// Records the generation's turn count from its single member writer.
  pub(crate) fn store_turns(&self, turns: u64) {
    self.turns.store(turns, Ordering::Relaxed);
  }

  /// Records the generation's item count from its single member writer.
  pub(crate) fn store_items(&self, items: u64) {
    self.items.store(items, Ordering::Relaxed);
  }
}

/// What the supervisor's driver reaches of one generation: its heartbeat; its waker, which holds
/// its run word; its stop signal; its claims; its downstream and request cells; and the cells `C`
/// that are its team's [`Ways`]' own. Each act of the driver's on that generation is one door of it,
/// which the `Sim`'s driver, the models and the team's driver all call: so no order between the
/// driver and a member is written twice.
///
/// No act awaits; none holds a lock of the crate's own while it calls a caller's code; and none
/// drops a caller's value but one: what an act lets go, it puts in the [`Letting`] lists that its
/// caller hands it. The one is a clone of the downstream that rested with a member. It can hold a
/// unit of room that another waits for, so the act that takes it out lets it go itself, under a
/// catch, as its last line: that unit waits for no thread. A clone's drop is bound not to block.
pub(crate) struct Reach<C, G: Claim, D> {
  member: Member,
  words: Arc<Words>,
  waker: std::sync::Arc<MemberWaker>,
  claims: Arc<Claims<G>>,
  cells: Arc<C>,
  downstream: Arc<DownstreamCell<D, G::Origin>>,
  request: Arc<GenRequestCell>,
}

/// What an act of the driver's reaches of the whole team: its flusher's waker, its record, and its
/// late lends.
pub(crate) struct TeamWords<'a, G: Claim> {
  pub(crate) flusher: &'a Waker,
  pub(crate) record: &'a Record,
  pub(crate) lends: &'a LateLends<G>,
}

/// How the driver finishes what an act leaves, while its team runs. A mark is told at once, on the
/// driver's own clone, which rests in no cell, and so is called whatever became of a member's or of
/// the flusher's: it reads no act in flight. What was handed to the late lends is worked off, and
/// what goes last goes to the lists.
///
/// The driver's own clone goes at the team's finish: a mark that comes with none stays untold, and
/// goes to the lists.
pub(crate) struct OnDriver<'a, G: Claim, D, O> {
  /// The driver's own clone of the downstream.
  pub(crate) driver: Option<&'a mut D>,
  pub(crate) team: TeamWords<'a, G>,
  pub(crate) letting: &'a mut Letting<G, D>,
  pub(crate) caught: &'a mut Vec<Caught>,
  output: PhantomData<fn() -> O>,
}

impl<'a, G: Claim, D, O> OnDriver<'a, G, D, O> {
  pub(crate) const fn new(
    driver: Option<&'a mut D>,
    team: TeamWords<'a, G>,
    letting: &'a mut Letting<G, D>,
    caught: &'a mut Vec<Caught>,
  ) -> Self {
    Self {
      driver,
      team,
      letting,
      caught,
      output: PhantomData,
    }
  }
}

impl<G: Claim, O, D: Downstream<G::Origin, O>> Acts<G> for OnDriver<'_, G, D, O> {
  fn tell(&mut self, owed: Owed<G::Origin>) {
    let left = match self.driver.as_deref_mut() {
      Some(driver) => {
        let record = self.team.record;
        let (untold, left) =
          acts::tell::<G::Origin, O, D>(driver, owed, None, record, || true, self.caught);
        debug_assert!(untold.is_none(), "the driver's own clone is never closed");
        left
      }
      None => owed.goes(),
    };
    left.leave_to(&mut self.letting.origins, &mut self.letting.rest);
  }

  fn help(&mut self, handed: usize) {
    let TeamWords { lends, record, .. } = self.team;
    work_off(self, lends, &record.tally, handed);
  }

  fn spend(&mut self, spent: Spent) {
    self.letting.spend(spent);
  }

  fn caught(&mut self) -> &mut Vec<Caught> {
    self.caught
  }
}

/// How the driver's drop, and its frame's, finish what an act leaves: each claim is settled, and no
/// mark is told. What is left goes to the lists.
pub(super) struct OnDrop<'a, G: Claim, D> {
  pub(super) record: &'a Record,
  pub(super) lends: &'a LateLends<G>,
  pub(super) letting: &'a mut Letting<G, D>,
  pub(super) caught: &'a mut Vec<Caught>,
}

impl<G: Claim, D> Acts<G> for OnDrop<'_, G, D> {
  fn tell(&mut self, owed: Owed<G::Origin>) {
    owed
      .goes()
      .leave_to(&mut self.letting.origins, &mut self.letting.rest);
  }

  fn help(&mut self, handed: usize) {
    let (lends, record) = (self.lends, self.record);
    work_off(self, lends, &record.tally, handed);
  }

  fn spend(&mut self, spent: Spent) {
    self.letting.spend(spent);
  }

  fn caught(&mut self) -> &mut Vec<Caught> {
    self.caught
  }
}

/// What an enlistment answers.
pub(crate) enum Enlisted {
  /// The team's ways enlisted the member, and then its downstream cell was filled.
  Done,
  /// Not yet: the flusher's cell holds no clone yet. Nothing of the generation changed: the clone
  /// went to the lists, for the guard to let go.
  NotYet,
}

/// What a reclaim answers.
#[must_use = "the driver tells its observer"]
pub(crate) struct Reclaimed {
  /// A `Defect`'s text, where a generation that never served held claims.
  pub(crate) defect: Option<&'static str>,
  /// What became of the member's streams, where the team has them.
  pub(crate) reassigned: Option<Reassignment>,
}

impl<C, G: Claim, D> Reach<C, G, D> {
  /// A generation of `member`'s, which `waker` wakes, over its team's own `cells` for it: its words,
  /// its claims, and its downstream and request cells, all new, and its cells empty. The words are
  /// born with the woken mark set, here and nowhere else: so a thread's first park returns at once,
  /// whoever starts the thread.
  pub(crate) fn new(member: Member, waker: std::sync::Arc<MemberWaker>, cells: Arc<C>) -> Self {
    waker.run().wake();
    let words = Arc::new(Words::new(Waker::from(std::sync::Arc::clone(&waker))));
    Self {
      member,
      words,
      waker,
      claims: Arc::new(Claims::new()),
      cells,
      downstream: Arc::new(DownstreamCell::new()),
      request: Arc::new(RequestCell::new()),
    }
  }

  pub(crate) const fn member(&self) -> Member {
    self.member
  }

  pub(crate) const fn words(&self) -> &Arc<Words> {
    &self.words
  }

  #[cfg(test)]
  pub(crate) fn heartbeat(&self) -> &Heartbeat {
    self.words.heartbeat()
  }

  #[cfg(test)]
  pub(crate) const fn waker(&self) -> &std::sync::Arc<MemberWaker> {
    &self.waker
  }

  #[cfg(test)]
  pub(crate) fn stop(&self) -> &StopSignal {
    self.words.stop()
  }

  pub(crate) const fn claims(&self) -> &Arc<Claims<G>> {
    &self.claims
  }

  /// The generation's cells that are its team's ways' own.
  pub(crate) const fn cells(&self) -> &Arc<C> {
    &self.cells
  }

  pub(crate) const fn downstream(&self) -> &Arc<DownstreamCell<D, G::Origin>> {
    &self.downstream
  }

  pub(crate) const fn request(&self) -> &Arc<GenRequestCell> {
    &self.request
  }

  /// The enlistment of `clone`: the team's `way` enlists the member FIRST, and the downstream cell
  /// is filled LAST, whose fill wakes the member that waits on it; that member then finds where its
  /// work comes from. What a cell hands back goes to the lists.
  ///
  /// No member is enlisted before the flusher's cell holds its first clone: until then the answer
  /// is [`Enlisted::NotYet`], nothing changes, and the clone goes to the lists, for the guard to let
  /// go: an answer that its driver drops holds nothing of a caller's. So no member pushes a late
  /// mark while no clone exists to tell it on, and no driver has to remember to wait.
  pub(crate) fn enlist<W, O>(
    &self,
    way: &W,
    flusher: &FlusherCell<D>,
    clone: D,
    acts: &mut OnDriver<'_, G, D, O>,
  ) -> Enlisted
  where
    W: Ways<Cells = C, Claim = G>,
    D: Downstream<G::Origin, O>,
  {
    if flusher.is_never_filled() {
      acts.letting.clones.push(clone);
      return Enlisted::NotYet;
    }
    let waker = Waker::from(std::sync::Arc::clone(&self.waker));
    way.enlist(&self.cells, self.member, &waker, acts);
    if let Err(clone) = self.downstream.fill(clone, acts.caught) {
      acts.letting.clones.push(clone);
    }
    Enlisted::Done
  }

  /// The driver could make no clone for the enlistment, or for a vacated cell's refill: the
  /// team's count of the downstream's panics in `record` moves, once, and the generation's own cells
  /// and its downstream cell are closed empty, which wakes the member: it ends as at a crash. No
  /// claim is closed.
  pub(crate) fn enlist_failed<W: Ways<Cells = C>>(
    &self,
    way: &W,
    record: &Record,
    caught: &mut Vec<Caught>,
  ) {
    record.faulted();
    way.shut(&self.cells, caught);
    if let Some(clone) = self.downstream.close(caught).rested {
      let_go(clone, CallbackKind::Drop, caught);
    }
  }

  /// Closes the generation's cells in the reclaim's order, and touches no claim: a finish's, and
  /// the teardown's, for a generation that no reclaim closed. The clone that rested goes to the
  /// lists, since somebody is still to be answered.
  pub(super) fn close_cells<W: Ways<Cells = C>>(
    &self,
    way: &W,
    letting: &mut Letting<G, D>,
    caught: &mut Vec<Caught>,
  ) {
    if let Some(clone) = self.downstream.close(caught).rested {
      letting.clones.push(clone);
    }
    self.close_request(letting, caught);
    way.shut(&self.cells, caught);
  }

  /// Closes the request cell. A parked reserve is let go there. A parked reply is withdrawn here,
  /// so that its service works no request that nobody waits for; what it holds of a caller's goes
  /// to the lists.
  fn close_request(&self, letting: &mut Letting<G, D>, caught: &mut Vec<Caught>) {
    if let Some(mut reply) = self.request.close(caught) {
      reply.withdraw(caught);
      letting.replies.push(reply);
    }
  }

  /// A pass: for `Woken`, the team's `way` passes on what waits for the member's take. For every
  /// standing, and only where the downstream cell reads a door's wait parked, a fresh clone, which
  /// `make_clone` makes from the driver's own, under a catch, takes the old one's place; a fresh one
  /// that is refused goes to the lists. Then
  /// the request cell's parked reserve is passed on, and the team's flusher waker is called: always
  /// for `Woken`, and else only where a clone was changed, or where a waiter rests in the member's
  /// downstream cell: for a flush, whose grant, over a downstream that the team's clones share, the
  /// flusher's round uses; or for a clone, which costs a round for nothing. It wakes no member
  /// itself: the cells do.
  /// A clone that panics moves the team's count in its record, and goes into `caught`, as a
  /// `Clone`: that step does nothing more. Last, the old clone is let go here, under a catch: the
  /// unit of room that it may hold goes on in its drop, and waits for no other thread. What that
  /// drop panicked with goes into `caught`, as a `Drop`. What became of the member's streams, where
  /// the team has them, is answered.
  pub(crate) fn pass_on<W, O>(
    &self,
    way: &W,
    standing: Standing,
    make_clone: impl FnOnce(&D) -> D,
    acts: &mut OnDriver<'_, G, D, O>,
  ) -> Option<Reassignment>
  where
    W: Ways<Cells = C, Claim = G>,
    D: Downstream<G::Origin, O>,
  {
    let woken = standing == Standing::Woken;
    let reassigned = if woken {
      way.pass_over(&self.cells, self.member, acts)
    } else {
      None
    };
    let mut passed = None;
    if self.downstream.is_parked()
      && let Some(driver) = acts.driver.as_deref()
    {
      // The closure runs the caller's clone alone, and touches nothing of the crate's.
      match catch_unwind(AssertUnwindSafe(|| make_clone(driver))) {
        Ok(fresh) => match self.downstream.pass_on(fresh, acts.caught) {
          Ok(old) => passed = Some(old),
          Err(fresh) => acts.letting.clones.push(fresh),
        },
        Err(payload) => {
          acts.team.record.faulted();
          acts.caught.push(Caught::new(CallbackKind::Clone, payload));
        }
      }
    }
    self.request.pass_on(acts.caught);
    if woken || passed.is_some() || self.downstream.has_waiter() {
      wake_caught(acts.team.flusher, acts.caught);
    }
    if let Some(old) = passed {
      let_go(old, CallbackKind::Drop, acts.caught);
    }
    reassigned
  }

  /// The generation's reclaim, whole. The downstream cell is closed FIRST. Then the claims are
  /// closed with `outcome`; then the team's `way` is told that the member left; and then each claim
  /// that came back is settled so, and its `settled` mark carries that outcome's fate; and each
  /// mark that a member's settle left owed in its place comes back with them. The way hears of it
  /// between the two: whoever its wakes run reads the member's claims closed, and a settle comes to
  /// a team that has dealt with the member's streams. Where a mark's first place is the one that
  /// the close named for an act in flight, the mark waits in the cell for that act, and every other
  /// is told at once, on `driver`, the driver's own clone. This loop alone reads a mark against the
  /// act in flight, and withholds it: what a generation's claims hold are the items of its own
  /// turn. Whatever else the driver tells, it tells at once. Then what the settles left of the
  /// items' streams is finished. Then the request cell is closed, whose parked reply is withdrawn,
  /// and the generation's own cells; then the team's flusher waker is called. Last, the clone that
  /// rested in the downstream cell is let go here, under a catch, as a pass lets its old one go.
  ///
  /// With no outcome, the claims are closed with `Dropped`, which answers no claim of a generation
  /// that never served; a claim that it does answer goes to the lists, and the answer is a
  /// `Defect`'s text, for the caller to tell.
  pub(crate) fn reclaim<W, O>(
    &self,
    way: &W,
    outcome: Option<Unanswered<Infallible>>,
    acts: &mut OnDriver<'_, G, D, O>,
  ) -> Reclaimed
  where
    W: Ways<Cells = C, Claim = G>,
    D: Downstream<G::Origin, O>,
  {
    let closing = self.downstream.close(acts.caught);
    // The marks that the close found owed in their places, then those of the claims it settles.
    let mut owed = Vec::new();
    let closed_with = outcome.clone().unwrap_or(Unanswered::Dropped);
    let answered = self.claims.close(closed_with, &mut owed);
    let reassigned = way.depart(&self.cells, self.member, outcome.as_ref(), acts);
    let mut defect = None;
    let mut afters = After::default();
    match outcome {
      Some(outcome) => {
        for claim in answered {
          let outcome = Outcome::Unanswered(outcome.cast());
          let tally = &acts.team.record.tally;
          let (mark, after) = claim.settle_for_mark(outcome, tally, true, acts.caught);
          owed.push(mark);
          afters.join(after);
        }
      }
      None => {
        if !answered.is_empty() {
          defect = Some(UNSERVED_CLAIMS);
        }
        acts.letting.claims.extend(answered);
      }
    }
    for owed in owed {
      // The mark of the item that the act in flight names waits in the cell for that act.
      let owed = if closing.in_flight == Some(owed.at()) {
        match self.downstream.withhold(owed) {
          Ok(()) => continue,
          Err(owed) => owed,
        }
      } else {
        owed
      };
      acts.tell(owed);
    }
    afters.finish(acts);
    self.close_request(acts.letting, acts.caught);
    way.shut(&self.cells, acts.caught);
    wake_caught(acts.team.flusher, acts.caught);
    if let Some(clone) = closing.rested {
      let_go(clone, CallbackKind::Drop, acts.caught);
    }
    Reclaimed { defect, reassigned }
  }

  /// A sample of the generation: its one reading, [`sample`], with `turns` for its count of turns
  /// and `finish`es.
  /// Where the downstream cell read vacated, and the team's `late` marks were drained since its
  /// generation last owed them a mark, the act refills it: `make_clone` makes a fresh clone from
  /// the driver's own, under a catch, once the reading has let the cell's lock go; then the cell's
  /// refill, which takes the lock again, reads the late marks' drains again, clears the word, and
  /// wakes the member that waits. A cell whose generation's late batch still waits undrained is
  /// refilled at a later sample: so no generation adds a second batch while its first waits. A
  /// clone that cannot be made is [`enlist_failed`](Self::enlist_failed), which moves the count
  /// once and closes both cells.
  pub(crate) fn sample<W, O>(
    &self,
    way: &W,
    turns: u64,
    make_clone: impl FnOnce(&D) -> D,
    late: &LateMarks<G::Origin>,
    acts: &mut OnDriver<'_, G, D, O>,
  ) -> Sample
  where
    W: Ways<Cells = C, Claim = G>,
    D: Downstream<G::Origin, O>,
  {
    let sampled = sample(
      self.member,
      self.words.heartbeat(),
      self.waker.run(),
      &self.downstream,
      &self.request,
      late,
      &self.claims,
      turns,
    );
    if sampled.refill
      && let Some(driver) = acts.driver.as_deref()
    {
      // The closure runs the caller's clone alone, and touches nothing of the crate's.
      match catch_unwind(AssertUnwindSafe(|| make_clone(driver))) {
        Ok(fresh) => {
          if let Err(fresh) = self.downstream.refill(fresh, late, acts.caught) {
            acts.letting.clones.push(fresh);
          }
        }
        Err(payload) => {
          acts.caught.push(Caught::new(CallbackKind::Clone, payload));
          self.enlist_failed(way, acts.team.record, acts.caught);
        }
      }
    }
    sampled.sample
  }

  /// The driver's fence: its swap of the heartbeat, from `from`. Answers whether it won.
  pub(crate) fn fence(&self, from: Reading) -> bool {
    self.words.heartbeat().fence(from)
  }

  /// The driver's signal: the stop is raised, and THEN the member is woken, and so is each wait of
  /// its doors that was parked with another waker than the member's own. A door puts its wait in, and
  /// THEN reads the stop: so either the signal finds the wait, or the door finds the stop raised.
  /// What a waker panicked with goes into `caught`, as a `Waker`.
  pub(crate) fn signal(&self, caught: &mut Vec<Caught>) {
    self.words.stop().raise(caught);
    let member = Waker::from(std::sync::Arc::clone(&self.waker));
    self.request.rouse(&member, caught);
    self.downstream.rouse(&member, caught);
  }
}
