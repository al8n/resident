//! A member's hands: opening a batch, running the ledger, settling claims, and handing back.

use core::{
  any::Any,
  fmt,
  marker::PhantomData,
  mem,
  panic::AssertUnwindSafe,
  task::{Context, Poll, Waker},
};
use std::{collections::VecDeque, panic::catch_unwind};

use packvec::Utf8Bytes;

use super::way::{
  Downward, Filed, Flushed, Mark, Marked, Out, flush, flush_once, held_mark, mark, owe,
  raise_flusher, settled_mark,
};
#[cfg(test)]
use super::{doors::MemberDoors, way::DoorState};
use crate::{
  CallbackKind, Claim, Defect, Displacement, Downstream, Fault, Fingerprint, Loss, LossKind,
  Member, Outcome, OutcomeKind, Unanswered,
  acts::{self, Acts, work_off},
  after::{After, Spent},
  catch::{Caught, discard, dispose, let_go, message},
  cell::{DownstreamCell, LateMarks, Owed, Taken},
  claim::{Claims, Guarded, LateLends, Settlement},
  entry::Kept,
  envelope::Envelope,
  fact::{Fact, Stage, TurnKind},
  heartbeat::{Beat, Fenced, Heartbeat},
  held::Held,
  ledger::{Action, Input, Ledger, LostBatch},
  pooled::{Suspects, Unsent},
  quarantine::Quarantine,
  record::Record,
  requests::{GenRequestCell, ServiceCell},
  sync::Arc,
};

/// What the `Defect` of a full suspects lane says.
pub(crate) const SUSPECTS_FULL: &str = "the suspects lane was full";

/// What was said of a loss whose `Fatal` fault's `Display` panicked.
pub(crate) const FAULT_UNWRITTEN: &str = "the fault's `Display` panicked";

/// What a member's hands are made over: its shares of what the member and its team hold together.
pub(crate) struct Shares<I, G: Claim, D> {
  /// The generation's claims, which its supervisor's driver closes.
  pub(crate) claims: Arc<Claims<G>>,
  /// The generation's downstream cell.
  pub(crate) downstream: Arc<DownstreamCell<D, G::Origin>>,
  pub(crate) request: Arc<GenRequestCell>,
  pub(crate) services: Arc<ServiceCell>,
  /// The team's blamed fingerprints.
  pub(crate) quarantine: Arc<Quarantine>,
  /// The member's own sender on the team's channel, where a suspect is sent again.
  pub(crate) suspects: Box<dyn Suspects<I, G> + Send>,
  /// Raises the team's flusher.
  pub(crate) flusher: Waker,
  /// The team's late marks: where a `settled` mark goes that finds no clone in the downstream
  /// cell.
  pub(crate) late: Arc<LateMarks<G::Origin>>,
  /// The team's late lends: where the claims go, unsettled, of a batch that the lend brings to
  /// closed claims.
  pub(crate) lends: Arc<LateLends<G>>,
  /// The team's record, which counts the downstream's panics in a row.
  pub(crate) record: Arc<Record>,
  /// The body's `fingerprint`.
  pub(crate) fingerprint: fn(&I) -> Option<Fingerprint>,
}

impl<I, G: Claim, D> Drop for Shares<I, G, D> {
  /// Never unwinds: the member's own sender, the last of which closes the team's channel, which
  /// runs the wakers of whoever waits on it, and the flusher's waker, whose drop is another party's
  /// code, are let go, each under a catch, with nobody to tell; and so wherever the shares go, in
  /// their hands or before they reach them. What they share besides lets go of what it holds
  /// under catches of its own.
  fn drop(&mut self) {
    discard(mem::replace(&mut self.suspects, Box::new(Nowhere)));
    discard(mem::replace(&mut self.flusher, Waker::noop().clone()));
  }
}

impl<I, G: Claim, D> Shares<I, G, D> {
  /// The way below, for `member`: the generation's downstream cell, the team's late marks, its
  /// flusher's waker and its record.
  pub(super) fn way(&self, member: Member) -> Downward<'_, D, G::Origin> {
    Downward {
      cell: &self.downstream,
      late: &self.late,
      flusher: &self.flusher,
      record: &self.record,
      by: Some(member),
    }
  }
}

/// What a lend does with `guards`, the claims it brought to claims that were closed with
/// `outcome`: none of them becomes a claim of the generation that was reclaimed. They go to the
/// team's late `lends`, unsettled, with that outcome, and the flusher's waker is called after it,
/// under a catch: a round of the flusher settles each so, and tells its `settled` mark. Where the
/// late lends are closed, the team has finished: each is settled here, with that outcome, and no
/// mark. What a waker's call, or a `settle`, panicked with goes into `caught`.
pub(crate) fn hand_back<G: Claim, D>(
  way: Downward<'_, D, G::Origin>,
  lends: &LateLends<G>,
  guards: &mut Vec<Guarded<G>>,
  outcome: &Unanswered<core::convert::Infallible>,
  caught: &mut Vec<Caught>,
) {
  if lends.hand(guards, outcome) {
    raise_flusher(way, caught);
  } else {
    // Every claim is settled before the first origin is let go.
    let untold: Vec<_> = guards
      .drain(..)
      .map(|guard| {
        let outcome = Outcome::Unanswered(outcome.cast());
        guard.settle_for_mark(outcome, &way.record.tally, true, caught)
      })
      .collect();
    for (owed, after) in untold {
      owed.let_go(caught);
      after.let_go(caught);
    }
  }
}

/// One payload of a turn, with what it is filed under.
pub(super) struct Place<I, Origin> {
  item: I,
  filed: Filed<Origin>,
}

/// Where a member's [`Intake`] opens what a take brought: the lists of its hands that a lend fills.
pub(crate) struct Opened<'h, I, G: Claim> {
  member: Member,
  places: &'h mut Vec<Option<Place<I, G::Origin>>>,
  guards: &'h mut Vec<Guarded<G>>,
  lost: &'h mut Option<Arc<LostBatch>>,
  second: &'h mut bool,
}

impl<I, G: Claim> Opened<'_, I, G> {
  /// One item of the turn, with the guard of its claim, which knows where it was first received,
  /// and the member's copy of its origin.
  pub(crate) fn push(&mut self, item: I, guard: Guarded<G>, origin: G::Origin) {
    let first = guard.first();
    debug_assert!(
      first.is_some(),
      "a suspect keeps the place it was first received at"
    );
    let filed = Filed {
      origin,
      first: first.unwrap_or_default(),
      by: Some(self.member),
    };
    self.places.push(Some(Place { item, filed }));
    self.guards.push(guard);
  }

  /// The turn's one item is a suspect of `batch`, which its turn keeps.
  pub(crate) fn suspect(&mut self, batch: Option<Arc<LostBatch>>) {
    *self.lost = batch;
  }

  /// The turn's one item is prepared for the second time.
  pub(crate) fn again(&mut self) {
    *self.second = true;
  }
}

/// A member's hands, for one built state: they own its ledger, and run what it answers over the
/// member's shares. They tell the observer nothing themselves: their holder drains what they
/// caught, and their defects.
pub(crate) struct Hands<I, G: Claim, D, O> {
  member: Member,
  label: Utf8Bytes,
  pub(super) ledger: Ledger,
  pub(super) shares: Shares<I, G, D>,
  /// The kind of the turn in hand.
  kind: TurnKind,
  /// Whether its one item is prepared for the second time.
  second: bool,
  /// A suspect's lost batch, which its turn keeps; or a loss's, which its first `Isolate` makes.
  lost: Option<Arc<LostBatch>>,
  /// What the ledger answered and is not run yet, the next action last.
  actions: Vec<Action>,
  /// The guards of what a take brought, on their way into the claims.
  guards: Vec<Guarded<G>>,
  /// The turn's payloads, each with what it is filed under: by their places in the batch until
  /// the lend, and by their places in the call once it has ended.
  pub(super) places: Vec<Option<Place<I, G::Origin>>>,
  /// What the last item that a turn worked was filed under, kept as its payloads are let go (at a
  /// non-loss report, or at the turn's end) until the loop hands it to its intake.
  pub(super) worked: Held<Filed<G::Origin>>,
  /// What the call is lent: its items, and what each is filed under.
  pub(super) items: Vec<I>,
  pub(super) filed: Vec<Filed<G::Origin>>,
  /// The loss that the quarantine held against each entry it refuses, by its place in the batch,
  /// in the order of those places. The ledger refuses the entries in that order, so each refusal
  /// takes the front once, and settling a batch costs one step for each entry refused.
  quarantined: VecDeque<(usize, Loss)>,
  /// The fingerprints that this turn read, each with its item's place in the batch, on their way to
  /// the items' claims.
  prints: Vec<(usize, Box<Fingerprint>)>,
  /// The blamed item's place, and its fingerprint, read from its claim at rest: the settle that
  /// blames it quarantines the fingerprint, once it has taken the claim and before it answers.
  blame: Option<(usize, Fingerprint)>,
  /// Whether the settle that blames the turn's item took its claim: whether this member blamed it.
  /// Where the supervisor settled the claim first, nobody did. It decides the `Lost` fact's
  /// `blamed`, and whether its `Explain` spends the lost batch's explanation, whether or not the
  /// item has a fingerprint.
  blamed: bool,
  /// Whether a refusal told a mark, so that the flush is polled once before the call, or before
  /// the turn's end where no call comes.
  marked: bool,
  /// A `Recoverable` fault, shared by each claim the call left; or a `Fatal` one, which nobody
  /// shares, let go after the state's drop.
  fault: Held<std::sync::Arc<G::Fault>>,
  /// What the call panicked with, let go after the state's drop.
  panic: Held<Box<dyn Any + Send>>,
  /// Whether the state was dropped since the last run.
  dropped: bool,
  /// What the call said: a panic's message, or a `Fatal` fault's text.
  reason: Utf8Bytes,
  /// The member's own loss, made where the call ended in one.
  loss: Option<Loss>,
  /// Whether the `Lost` fact is to be sealed with its lost batch.
  explain: bool,
  pub(super) caught: Vec<Caught>,
  /// What the settles of this turn's items left to be finished at its boundary.
  pub(super) after: After<G::Origin>,
  /// Why the turn's stream is interrupted at its boundary, where it is: the first cause stands.
  pub(super) cause: Option<Displacement>,
  defects: Vec<Defect>,
  output: PhantomData<fn() -> O>,
}

/// What a lend did with what a take brought.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lent {
  /// The claims were lent: a turn begins.
  Turn,
  /// Nothing came to lend: a take of nothing, or of a wake token alone.
  Nothing,
  /// The claims were closed: none of what the take brought became a claim of this generation's.
  /// Each went to the team's late lends, unsettled, with the outcome that closed the claims, for
  /// the flusher to settle so, and to tell; or, where the team has finished, it was settled so at
  /// the lend, with no mark.
  Closed,
}

/// How the body's call ended. What it holds of the caller's is held until the hands take it in,
/// so that an end dropped with it lets it go under a catch.
pub(crate) enum Ended<F> {
  /// It returned, with the body's own words.
  Returned(Held<Result<(), Fault<F>>>),
  /// It panicked, with this payload.
  Panicked(Held<Box<dyn Any + Send>>),
  /// A `prepare` returned, and the state stands: with a value, where `whole`, or with a fault. The
  /// member's intake has either, for the item's `advance`.
  Made {
    /// Whether the body said `Ok`.
    whole: bool,
  },
}

impl<F> Ended<F> {
  /// The end of a call that returned `returned`.
  pub(crate) const fn returned(returned: Result<(), Fault<F>>) -> Self {
    Self::Returned(Held::new(returned))
  }

  /// The end of a call that panicked with `payload`.
  pub(crate) const fn panicked(payload: Box<dyn Any + Send>) -> Self {
    Self::Panicked(Held::new(payload))
  }
}

/// What one run of the hands did.
#[derive(Debug)]
pub(crate) enum Ran {
  /// One action ran: run again.
  More,
  /// What is left was lent: the body is called now.
  Call,
  /// The body's state is dropped now, under a catch.
  DropState,
  /// This fact is the member's to send, once it is sealed.
  Report(Unsealed),
  /// The member ends.
  Exit,
  /// The turn's item goes back into its stream's window: with what its `prepare` made, or, with
  /// `prepared` false, to be prepared once more.
  Rest {
    /// Whether its `prepare` returned.
    prepared: bool,
  },
  /// Nothing is left of this turn.
  Done,
  /// A heartbeat write inside the hands met the fence: the member lets go at once.
  Fenced,
}

/// A fact that waits for its member's last write.
pub(crate) struct Unsealed {
  fact: Fact,
  /// A suspect's lost batch, where its loss explains that batch's.
  batch: Option<Arc<LostBatch>>,
}

impl Unsealed {
  /// The fact, sealed. A `Lost` fact that follows an `Explain` explains its lost batch's loss where
  /// it is the first of that batch to be blamed alone: so it is sealed after the member's last
  /// write, and an explanation is spent only where it is told.
  pub(crate) fn seal(self) -> Fact {
    let Self { mut fact, batch } = self;
    if let Fact::Lost { explains, .. } = &mut fact
      && let Some(batch) = batch
      && batch.explain()
    {
      *explains = Some(batch.member());
    }
    fact
  }
}

impl fmt::Debug for Unsealed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Unsealed")
      .field("fact", &self.fact)
      .finish_non_exhaustive()
  }
}

/// Whether the caller of the claim at `at` let go of it, read as a turn's door reads it: outside
/// the claims' lock, and `true` only where the claim is still unsettled after the reading, since a
/// settlement by the supervisor during the reading comes first. An `is_withdrawn` that panics
/// reads `false`; what it panicked with goes into `caught`, as does what a `settle` panicked with
/// where the reading made one, each under its call's name. A claim that the reading settled, since
/// it came back to closed claims, owes its `settled` mark to the team, through `way`, and what its
/// stream left to be finished goes to `owes`.
pub(super) fn withdrawn<G: Claim, O, D: Downstream<G::Origin, O>>(
  claims: &Claims<G>,
  way: Downward<'_, D, G::Origin>,
  at: usize,
  owes: impl FnOnce(After<G::Origin>),
  caught: &mut Vec<Caught>,
) -> bool {
  // The closure reads through the claims' own door, which brings the claim back on an unwind.
  let read = catch_unwind(AssertUnwindSafe(|| {
    claims.read(
      at,
      &way.record.tally,
      caught,
      |owed, after, caught| {
        owes(after);
        owe::<G::Origin, O, D>(way, owed, caught);
      },
      G::is_withdrawn,
    )
  }));
  match read {
    Ok(withdrawn) => withdrawn == Some(true) && claims.holds(at),
    Err(payload) => {
      caught.push(Caught::new(CallbackKind::IsWithdrawn, payload));
      false
    }
  }
}

/// `item`'s fingerprint, as `read` answers it, under a catch. One that panics reads as none, and
/// what it panicked with goes into `caught`, as a `Fingerprint`.
fn read_fingerprint<I>(
  read: fn(&I) -> Option<Fingerprint>,
  item: &I,
  caught: &mut Vec<Caught>,
) -> Option<Fingerprint> {
  // The closure reads the item, and writes nothing of the crate's.
  match catch_unwind(AssertUnwindSafe(|| read(item))) {
    Ok(fingerprint) => fingerprint,
    Err(payload) => {
      caught.push(Caught::new(CallbackKind::Fingerprint, payload));
      None
    }
  }
}

impl<I, G: Claim, D: Downstream<G::Origin, O>, O> Hands<I, G, D, O>
where
  G::Fault: fmt::Display,
{
  /// The hands of `member`'s state, of the team `label`, over `shares`: from here on a blame that
  /// closes the member's claims has the team's quarantine.
  pub(crate) fn new(member: Member, label: Utf8Bytes, shares: Shares<I, G, D>) -> Self {
    shares.claims.blame_into(Arc::clone(&shares.quarantine));
    Self {
      member,
      label,
      ledger: Ledger::new(member),
      shares,
      kind: TurnKind::Fresh,
      second: false,
      lost: None,
      actions: Vec::new(),
      guards: Vec::new(),
      places: Vec::new(),
      worked: Held::empty(),
      items: Vec::new(),
      filed: Vec::new(),
      quarantined: VecDeque::new(),
      prints: Vec::new(),
      blame: None,
      blamed: false,
      marked: false,
      fault: Held::empty(),
      panic: Held::empty(),
      dropped: false,
      reason: Utf8Bytes::new(),
      loss: None,
      explain: false,
      caught: Vec::new(),
      after: After::default(),
      cause: None,
      defects: Vec::new(),
      output: PhantomData,
    }
  }

  /// The lend: `open` opens what a take brought, and answers the kind of its turn; and its claims
  /// rest in the member's claims. It runs the crate's own lines alone, with no code of a caller's,
  /// but where the claims were closed, which the claims' lend reads under their lock, where their
  /// close writes it.
  ///
  /// Then none of what the take brought becomes a claim of this generation's: the take may have
  /// come after the reclaim, out of a receive that was out of its cell, and this member may never
  /// come back. Each claim goes to the team's late lends, unsettled, with the outcome that closed
  /// the claims, and the flusher's waker is called after it: a round of the flusher settles each
  /// so, and tells its `settled` mark. Where the team has finished, and its late lends are closed,
  /// each is settled here, with that outcome, and no mark. Each payload, and the member's copy of
  /// each origin, is let go under a catch.
  pub(crate) fn lend(&mut self, open: impl FnOnce(&mut Opened<'_, I, G>) -> TurnKind) -> Lent {
    debug_assert!(
      self.places.is_empty() && self.actions.is_empty() && self.items.is_empty(),
      "a take is lent once the turn before it is done"
    );
    self.kind = open(&mut Opened {
      member: self.member,
      places: &mut self.places,
      guards: &mut self.guards,
      lost: &mut self.lost,
      second: &mut self.second,
    });
    if self.guards.is_empty() {
      return Lent::Nothing;
    }
    let Some(outcome) = self.shares.claims.lend(&mut self.guards) else {
      return Lent::Turn;
    };
    hand_back(
      self.shares.way(self.member),
      &self.shares.lends,
      &mut self.guards,
      &outcome,
      &mut self.caught,
    );
    self.let_go_of_places(None);
    Lent::Closed
  }

  /// Reads what stands against each entry: whether its caller let go; and then the loss that the
  /// quarantine holds against its fingerprint, kept in the order of the entries' places. Then the
  /// ledger is told that the turn began.
  ///
  /// The item's first turn reads its fingerprint, whether the quarantine holds anything or not, and
  /// puts it with the item's claim. From then on it is the claim's: in a suspect's turn, and where
  /// the item is blamed, be it by a team whose member never comes back from this turn's call.
  ///
  /// Nothing is read against an item that a `prepare` began on already: from then on the team works
  /// it to its end, and its body asks by itself whether its caller let go.
  pub(crate) fn begin(&mut self) {
    let reads = self.kind != TurnKind::Advance && !self.second;
    let first = self.kind != TurnKind::Suspect && self.shares.quarantine.remembers();
    let watched = !self.shares.quarantine.is_empty();
    let mut entries = Vec::with_capacity(self.places.len());
    for at in 0..self.places.len() {
      let against = if !reads {
        None
      } else if withdrawn::<G, O, D>(
        &self.shares.claims,
        self.shares.way(self.member),
        at,
        |after| self.after.join(after),
        &mut self.caught,
      ) {
        Some(OutcomeKind::Withdrawn)
      } else if let Some(loss) = self.blamed(at, first, watched) {
        self.quarantined.push_back((at, loss));
        Some(OutcomeKind::Quarantined)
      } else {
        None
      };
      entries.push(against);
    }
    if !self.prints.is_empty() {
      self.shares.claims.keep_prints(&mut self.prints);
    }
    self.handle(Input::Began {
      kind: self.kind,
      second: self.second,
      entries,
    });
  }

  /// Runs the next action that the ledger answered. A one-shot flush after refusals runs under
  /// `Emitting`, through `heartbeat` and `beat`.
  pub(crate) fn run(&mut self, heartbeat: &Heartbeat, beat: &Beat) -> Ran {
    if mem::take(&mut self.dropped) {
      if let Some(payload) = self.panic.take() {
        let_go(payload, CallbackKind::Drop, &mut self.caught);
      }
      if let Some(fault) = self.fault.take() {
        let_go(fault, CallbackKind::Drop, &mut self.caught);
      }
    }
    let Some(action) = self.actions.pop() else {
      return self.done(heartbeat, beat);
    };
    match action {
      Action::Refuse(at, why) => {
        self.refuse(at, why);
        Ran::More
      }
      Action::Lend => {
        if self.lend_to_the_call(heartbeat, beat).is_err() {
          Ran::Fenced
        } else {
          Ran::Call
        }
      }
      Action::Settle(at, kind) => {
        self.settle(at, kind);
        Ran::More
      }
      Action::Quarantine(at) => {
        self.quarantine(at);
        Ran::More
      }
      // The lost item of a `prepare` goes to no lane of suspects: it waits in its stream's window.
      Action::Isolate(_) if self.kind == TurnKind::Prepare => Ran::Rest { prepared: false },
      Action::Isolate(at) => {
        self.isolate(at);
        Ran::More
      }
      Action::DropState => {
        self.dropped = true;
        Ran::DropState
      }
      Action::Explain => {
        // Only a member that blamed its item explains: one whose claim the supervisor settled
        // first blamed nothing, and leaves the batch's explanation to a suspect that is blamed.
        self.explain = self.blamed;
        Ran::More
      }
      Action::Report(fact) => Ran::Report(self.report(fact)),
      Action::Exit => Ran::Exit,
      Action::Rest => Ran::Rest { prepared: true },
      // The refusal before an `Interrupt` noted its cause, with the loss that quarantined the item:
      // the boundary interrupts the stream.
      Action::Interrupt(_) => {
        debug_assert!(
          self.kind.in_a_stream(),
          "a pooled turn is never interrupted"
        );
        Ran::More
      }
    }
  }

  /// The stage of the turn in hand: what a heartbeat names, inside its call and behind a lost one.
  pub(crate) const fn stage(&self) -> Stage {
    self.kind.stage()
  }

  /// The turn's one item leaves these hands unsettled. Its `requeued` is told first, with the claim
  /// at rest, so that a mark that never returns leaves the claim where the supervisor settles it;
  /// then the claim is taken.
  ///
  /// None: the supervisor has closed the claims, and what stood there reads its outcome. A mark
  /// that found no clone keeps nobody: a `prepare` has no door that could have taken the clone out,
  /// so the item's `begun` found none either.
  pub(crate) fn requeue(&mut self) -> Option<Kept<I, G>> {
    let place = self.places.first()?.as_ref()?;
    if !self.shares.claims.holds(0) {
      return None;
    }
    let marked = mark::<G::Origin, O, D>(
      self.shares.way(self.member),
      Mark::Requeued,
      Some(place.filed.first),
      || place.filed.parent(),
      &mut self.caught,
    );
    if matches!(marked, Marked::Closed) {
      return None;
    }
    let claim = self.shares.claims.take(0)?;
    let Place { item, filed } = self.places.first_mut().and_then(Option::take)?;
    Some((item, claim, filed.origin))
  }

  /// The turn's items, and its doors, for one call into the body. What a caller's code panicked
  /// with at the doors comes back to the hands, an unwind out of `call` too.
  #[cfg(test)]
  pub(crate) fn with_doors<R>(
    &mut self,
    state: DoorState<'_>,
    call: impl FnOnce(&[I], &mut MemberDoors<'_, G, D>) -> R,
  ) -> R {
    let mut doors = Drained {
      doors: MemberDoors::new(
        &mut self.ledger,
        &self.shares.claims,
        self.shares.way(self.member),
        &self.filed,
        state,
      ),
      into: &mut self.caught,
      after: &mut self.after,
      cause: &mut self.cause,
    };
    call(self.items.as_slice(), &mut doors.doors)
  }

  /// The body is not called: the state of the turn's stream could not be made. The turn's one item
  /// is settled `Unopened`, with its mark, and so is its stream interrupted at the boundary. Its
  /// payload goes back to its place, as [`conclude`](Self::conclude) puts it. The ledger is told
  /// that the team gave the item up, and then of a call that returned: nothing is left, nobody is
  /// blamed, and no recovery is told.
  pub(crate) fn unopened(&mut self) {
    self.back_to_their_places();
    if let Some(claim) = self.shares.claims.take(0) {
      let Settlement {
        mark, own, after, ..
      } = self.shares.claims.settle_taken(
        0,
        claim,
        Unanswered::Displaced(Displacement::Unopened),
        Outcome::Unanswered,
        |_| {},
        &self.shares.record.tally,
        &mut self.caught,
      );
      self.after.join(after);
      settled_mark::<G, O, D>(
        self.shares.way(self.member),
        &self.shares.claims,
        0,
        mark,
        &mut self.caught,
      );
      if let Some(own) = own {
        let_go(own, CallbackKind::Drop, &mut self.caught);
      }
    }
    note(&mut self.cause, Displacement::Unopened);
    self.handle(Input::GivenUp(0));
    self.handle(Input::CallReturned(Err(Fault::Recoverable(()))));
  }

  /// What the call was lent goes back to its places: each payload, with what it is filed under.
  fn back_to_their_places(&mut self) {
    let filed = self.filed.drain(..);
    self.places.extend(
      self
        .items
        .drain(..)
        .zip(filed)
        .map(|(item, filed)| Some(Place { item, filed })),
    );
  }

  /// Whether the turn's one item ends its stream.
  pub(super) fn is_last(&self) -> bool {
    self.filed.first().is_some_and(|filed| filed.first.last)
  }

  /// Finishes what the settles of this turn left, as a member does at its boundary; and answers the
  /// runner that did, for what follows, with the cause that the turn's stream is interrupted for.
  pub(super) fn finish<'a>(
    &'a mut self,
    heartbeat: &'a Heartbeat,
    beat: &'a Beat,
  ) -> (Option<Displacement>, OnMember<'a, G, D, O>) {
    let cause = self.cause.take();
    let after = mem::take(&mut self.after);
    let mut acts = self.acts(heartbeat, beat);
    after.finish::<G>(&mut acts);
    (cause, acts)
  }

  /// How this member finishes what an act of its team's table leaves.
  pub(super) fn acts<'a>(
    &'a mut self,
    heartbeat: &'a Heartbeat,
    beat: &'a Beat,
  ) -> OnMember<'a, G, D, O> {
    OnMember {
      way: self.shares.way(self.member),
      lends: &self.shares.lends,
      heartbeat,
      beat,
      caught: &mut self.caught,
      output: PhantomData,
    }
  }

  /// Leaves what the settles of this turn left to the team, as a member does that lets go: the
  /// flusher tells and settles it.
  pub(super) fn leave(&mut self) {
    let after = mem::take(&mut self.after);
    after.finish::<G>(&mut acts::OnCaller {
      late: &self.shares.late,
      lends: &self.shares.lends,
      flusher: &self.shares.flusher,
      caught: &mut self.caught,
    });
  }

  /// The call ended so: the ledger is told, and what it answers waits to be run. Where it answers a
  /// loss, the member's own `Loss` is made now, before any action runs, from the five values its
  /// supervisor makes its own from: the label, the member, the kind, what the turn left, and what
  /// was said.
  ///
  /// What a `Fatal` fault said is its `Display`, read under a catch. One that panics says
  /// [`FAULT_UNWRITTEN`], and its panic is kept as a `Display`'s. The loss goes on as declared.
  pub(crate) fn conclude(&mut self, ended: Ended<G::Fault>) {
    self.back_to_their_places();
    let ended = match ended {
      Ended::Returned(returned) => Ok(returned.into_inner()),
      Ended::Panicked(payload) => Err(payload),
      Ended::Made { whole } => {
        // The fault is the item's `advance`'s to read: no claim takes a share of it.
        let returned = if whole {
          Ok(())
        } else {
          Err(Fault::Recoverable(()))
        };
        self.handle(Input::CallReturned(returned));
        return;
      }
    };
    let input = match ended {
      Ok(None | Some(Ok(()))) => Input::CallReturned(Ok(())),
      Ok(Some(Err(Fault::Recoverable(fault)))) => {
        self.fault = Held::new(std::sync::Arc::new(fault));
        Input::CallReturned(Err(Fault::Recoverable(())))
      }
      Ok(Some(Err(Fault::Fatal(fault)))) => {
        // The closure reads the fault, which stays the hands' to let go, and writes nothing of the
        // crate's: a `Display` that panics costs the loss its text, and nothing else.
        self.reason = match catch_unwind(AssertUnwindSafe(|| fault.to_string())) {
          Ok(text) => Utf8Bytes::from(text),
          Err(payload) => {
            self
              .caught
              .push(Caught::new(CallbackKind::Display, payload));
            Utf8Bytes::from_static(FAULT_UNWRITTEN)
          }
        };
        // It goes after the state's drop, as a panic's payload does: every claim that the call
        // left is settled by then.
        self.fault = Held::new(std::sync::Arc::new(fault));
        Input::CallReturned(Err(Fault::Fatal(())))
      }
      Err(payload) => {
        self.reason = payload
          .get()
          .map_or_else(Utf8Bytes::default, |payload| message(&**payload));
        self.panic = payload;
        Input::Panicked
      }
    };
    self.handle(input);
    for action in &self.actions {
      if let Action::Report(Fact::Lost { kind, left, .. }) = action {
        self.loss = Some(Loss::new(
          self.label.clone(),
          self.member,
          *kind,
          *left,
          self.reason.clone(),
        ));
      }
    }
  }

  /// A `finish` panicked with `payload`: the member's state is lost, with nothing in hand. No turn is
  /// in flight, so the ledger is not asked. What follows is what follows a call's loss: the state's
  /// drop, the payload's, the report, the end.
  pub(crate) fn finish_panicked(&mut self, payload: Held<Box<dyn Any + Send>>) {
    self.reason = payload
      .get()
      .map_or_else(Utf8Bytes::default, |payload| message(&**payload));
    self.panic = payload;
    let lost = Fact::Lost {
      member: self.member,
      kind: LossKind::Panicked,
      turn: TurnKind::Fresh,
      left: 0,
      blamed: false,
      explains: None,
      reason: Utf8Bytes::new(),
    };
    // The next action stands last.
    self.actions = vec![Action::Exit, Action::Report(lost), Action::DropState];
  }

  /// One poll of the flush that follows a turn that returned: the clone is out for one poll of
  /// `poll_flush`, under a catch, and goes back with the waker it came out with, as `flush_once`
  /// puts it back. A flush lets no wait go: a clone that a door left its wait in, where the body
  /// dropped that door while it was pending or caught the panic of its `poll_ready`, comes back as
  /// one that a wait may be pending in, and the next item's first door changes it for a fresh one.
  /// Its member parks on a `Pending`: the waker of `cx` rests in the cell with the clone, in the
  /// same hold as the put, so that a reclaim's close after it wakes the member; a waiter there
  /// that wakes it already stays, and nothing is cloned.
  pub(crate) fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    match Out::flushing(self.shares.way(self.member), cx.waker()) {
      Taken::Held((out, parks)) => match flush::<G::Origin, O, D>(out, cx, parks, &mut self.caught)
      {
        Flushed::Ready | Flushed::Closed => Poll::Ready(()),
        Flushed::Pending => Poll::Pending,
      },
      Taken::Nothing | Taken::Closed => Poll::Ready(()),
    }
  }

  /// What a caller's own code panicked with at these hands, and at their doors, since the last
  /// call, each under the name of its call.
  pub(crate) fn caught(&mut self) -> Vec<Caught> {
    mem::take(&mut self.caught)
  }

  /// The defects of the crate's own that the hands met since the last call.
  pub(crate) fn defects(&mut self) -> Vec<Defect> {
    mem::take(&mut self.defects)
  }

  /// Tells the ledger `input`, and keeps what it answers to be run, the next action last.
  fn handle(&mut self, input: Input) {
    debug_assert!(
      self.actions.is_empty(),
      "the ledger is told an input once what it answered before has run"
    );
    self.ledger.handle(input, &mut self.actions);
    self.actions.reverse();
  }

  /// The loss that the quarantine holds against the fingerprint of the item at `at`, where it has
  /// one. `first`: it is the item's first turn, which reads that fingerprint, and keeps it. Else the
  /// item's claim has it, where one was read. `watched`: the quarantine holds something.
  fn blamed(&mut self, at: usize, first: bool, watched: bool) -> Option<Loss> {
    let fingerprint = if first {
      let place = self.places.get(at)?.as_ref()?;
      let read = read_fingerprint(self.shares.fingerprint, &place.item, &mut self.caught)?;
      self.prints.push((at, Box::new(read)));
      read
    } else if watched {
      self.shares.claims.fingerprint(at)?
    } else {
      return None;
    };
    if watched {
      self.shares.quarantine.blamed(&fingerprint)
    } else {
      None
    }
  }

  /// A refusal: the claim at `at`, where it is still there, is settled so, and then its `settled`
  /// mark is told, or owed to the team where the cell holds no clone; its payload is let go under a
  /// catch.
  fn refuse(&mut self, at: usize, why: OutcomeKind) {
    let place = self.places.get_mut(at).and_then(Option::take);
    let outcome = match why {
      OutcomeKind::Withdrawn => Some(Unanswered::Withdrawn),
      OutcomeKind::Quarantined => {
        let next = self.quarantined.pop_front();
        debug_assert!(
          next.as_ref().is_some_and(|(refused, _)| *refused == at),
          "the ledger refuses the quarantined entries in the order of their places"
        );
        next
          .filter(|(refused, _)| *refused == at)
          .map(|(_, loss)| Unanswered::Quarantined(loss))
      }
      OutcomeKind::Answered
      | OutcomeKind::Blamed
      | OutcomeKind::Displaced
      | OutcomeKind::Faulted
      | OutcomeKind::Forgotten
      | OutcomeKind::Stranded
      | OutcomeKind::Stopped
      | OutcomeKind::Dropped => None,
    };
    debug_assert!(
      outcome.is_some(),
      "an entry is refused as withdrawn, or as quarantined by a loss the quarantine held"
    );
    if self.kind.in_a_stream() {
      match &outcome {
        Some(Unanswered::Withdrawn) => note(&mut self.cause, Displacement::Withdrawn),
        Some(Unanswered::Quarantined(loss)) => {
          note(&mut self.cause, Displacement::Quarantined(loss.clone()));
        }
        _ => {}
      }
    }
    if let Some(outcome) = outcome
      && let Some(claim) = self.shares.claims.take(at)
    {
      let Settlement {
        mark, own, after, ..
      } = self.shares.claims.settle_taken(
        at,
        claim,
        outcome,
        Outcome::Unanswered,
        |_| {},
        &self.shares.record.tally,
        &mut self.caught,
      );
      self.after.join(after);
      self.marked |= settled_mark::<G, O, D>(
        self.shares.way(self.member),
        &self.shares.claims,
        at,
        mark,
        &mut self.caught,
      );
      if let Some(own) = own {
        let_go(own, CallbackKind::Drop, &mut self.caught);
      }
    }
    if let Some(place) = place {
      self.let_go_of(place);
    }
  }

  /// The lend to the call, once the refusals are done: the flush their marks called for; the
  /// claims, the payloads and what each is filed under, compacted to the places of the call; and a
  /// `begun` mark for each item lent, in order. A flush write that meets the fence stops before
  /// compaction or any `begun` mark.
  fn lend_to_the_call(&mut self, heartbeat: &Heartbeat, beat: &Beat) -> Result<(), Fenced> {
    if mem::take(&mut self.marked) {
      flush_once::<G::Origin, O, D>(
        self.shares.way(self.member),
        heartbeat,
        beat,
        &mut self.caught,
      )?;
    }
    self.shares.claims.compact();
    for place in self.places.drain(..).flatten() {
      self.items.push(place.item);
      self.filed.push(place.filed);
    }
    for filed in &self.filed {
      mark::<G::Origin, O, D>(
        self.shares.way(self.member),
        Mark::Begun,
        Some(filed.first),
        || filed.parent(),
        &mut self.caught,
      );
    }
    Ok(())
  }

  /// What the ledger's `kind` settles a claim with, after the call. `None` for a kind it never
  /// settles a claim with there.
  fn outcome(&self, kind: OutcomeKind) -> Option<Unanswered<G::Fault>> {
    let outcome = match kind {
      OutcomeKind::Forgotten => Some(Unanswered::Forgotten),
      OutcomeKind::Faulted => self
        .fault
        .get()
        .map(|fault| Unanswered::Faulted(std::sync::Arc::clone(fault))),
      OutcomeKind::Blamed => self.loss.clone().map(Unanswered::Blamed),
      OutcomeKind::Displaced => self
        .loss
        .clone()
        .map(|loss| Unanswered::Displaced(Displacement::Lost(loss))),
      OutcomeKind::Answered
      | OutcomeKind::Quarantined
      | OutcomeKind::Withdrawn
      | OutcomeKind::Stranded
      | OutcomeKind::Stopped
      | OutcomeKind::Dropped => None,
    };
    debug_assert!(
      outcome.is_some(),
      "the ledger settles a claim with an outcome the hands can name"
    );
    outcome
  }

  /// The claim at `at`, where it is still there, is settled so, and then its `settled` mark is
  /// told, or owed to the team where the cell holds no clone. One that the claims no longer hold
  /// was settled by the supervisor: nothing is told.
  ///
  /// A blame rests on the take, and on the one reading that decides the claim's outcome. A settle
  /// that blames its item, finds its claim, and reads the claims open, records that this member
  /// blamed the item, and quarantines its fingerprint, where it has one, between that reading and
  /// the answer: so a caller that reads `Blamed` finds the content quarantined already. Where the
  /// supervisor settled the claim first, or closed the claims after the take, its outcome stands,
  /// and nobody blamed the item: nothing is quarantined, the loss's fact names no blame, and its
  /// `Explain` spends nothing.
  fn settle(&mut self, at: usize, kind: OutcomeKind) {
    let blame = self.blame.take_if(|(blamed, _)| *blamed == at);
    let Some(outcome) = self.outcome(kind) else {
      return;
    };
    let Some(claim) = self.shares.claims.take(at) else {
      return;
    };
    let quarantine = &self.shares.quarantine;
    let loss = &self.loss;
    let blamed = &mut self.blamed;
    let Settlement {
      mark, own, after, ..
    } = self.shares.claims.settle_taken(
      at,
      claim,
      outcome,
      Outcome::Unanswered,
      |_| {
        if kind == OutcomeKind::Blamed {
          *blamed = true;
          if let Some((_, fingerprint)) = blame
            && let Some(loss) = loss
          {
            quarantine.add(fingerprint, loss.clone());
          }
        }
      },
      &self.shares.record.tally,
      &mut self.caught,
    );
    self.after.join(after);
    settled_mark::<G, O, D>(
      self.shares.way(self.member),
      &self.shares.claims,
      at,
      mark,
      &mut self.caught,
    );
    if let Some(own) = own {
      let_go(own, CallbackKind::Drop, &mut self.caught);
    }
  }

  /// The blamed item's fingerprint, as its claim at rest has it, kept for the settle that blames it.
  fn quarantine(&mut self, at: usize) {
    let fingerprint = self.shares.claims.fingerprint(at);
    self.blame = fingerprint.map(|fingerprint| (at, fingerprint));
  }

  /// The item at `at` is asked again, alone, and only where its `requeued` mark was told. The mark
  /// is told first, with the claim at rest, so that a mark that never returns leaves the claim
  /// where the supervisor settles it. Then the claim is taken, and sent again with its payload, the
  /// member's copy of its origin, and the loss's one lost batch. A suspect that is handed back
  /// reads `Displaced`, with its `settled` mark; where its lane was full, the hands keep a
  /// `Defect`.
  ///
  /// Where the mark found no clone, the suspect is not sent again: an item queued with no
  /// `requeued` reads below as one in a member's hands for good. Where the cell is closed, the
  /// claim stays at rest, and the reclaim that closed the cell settles it. Where the cell was
  /// vacated, the claim is settled `Displaced`, as a suspect that was handed back is, and its
  /// `settled` mark is owed to the team.
  fn isolate(&mut self, at: usize) {
    if !self.shares.claims.holds(at) {
      return;
    }
    let marked = match self.places.get(at) {
      Some(Some(place)) => mark::<G::Origin, O, D>(
        self.shares.way(self.member),
        Mark::Requeued,
        Some(place.filed.first),
        || place.filed.parent(),
        &mut self.caught,
      ),
      // No payload rests at `at`: the take below reads it again, as the defect it is.
      Some(None) | None => Marked::Told,
    };
    match marked {
      Marked::Told => {}
      Marked::Closed => return,
      Marked::NoClone => {
        self.settle(at, OutcomeKind::Displaced);
        return;
      }
    }
    let Some(claim) = self.shares.claims.take(at) else {
      return;
    };
    let place = self.places.get_mut(at).and_then(Option::take);
    debug_assert!(place.is_some(), "a claim lent to the call has its place");
    let Some(Place { item, filed }) = place else {
      return;
    };
    let member = self.member;
    let batch = Arc::clone(
      self
        .lost
        .get_or_insert_with(|| Arc::new(LostBatch::new(member))),
    );
    let Filed { origin, .. } = filed;
    let envelope = Envelope::suspect(item, claim, origin, batch);
    let suspects = &self.shares.suspects;
    // A send runs the wakers of whoever it wakes, which are not the crate's own code.
    let sent = catch_unwind(AssertUnwindSafe(|| suspects.resend(envelope)));
    let Unsent { envelope, full } = match sent {
      Ok(Ok(())) => return,
      Ok(Err(unsent)) => unsent,
      Err(payload) => {
        self.caught.push(Caught::new(CallbackKind::Waker, payload));
        return;
      }
    };
    let (item, claim, origin) = envelope.open();
    if let Some(loss) = self.loss.clone() {
      let displaced = Unanswered::Displaced(Displacement::Lost(loss));
      let Settlement {
        mark, own, after, ..
      } = self.shares.claims.settle_taken(
        at,
        claim,
        displaced,
        Outcome::Unanswered,
        |_| {},
        &self.shares.record.tally,
        &mut self.caught,
      );
      self.after.join(after);
      settled_mark::<G, O, D>(
        self.shares.way(self.member),
        &self.shares.claims,
        at,
        mark,
        &mut self.caught,
      );
      if let Some(own) = own {
        let_go(own, CallbackKind::Drop, &mut self.caught);
      }
    }
    let_go(item, CallbackKind::Drop, &mut self.caught);
    let_go(origin, CallbackKind::Drop, &mut self.caught);
    if full {
      self.defects.push(Defect::new(SUSPECTS_FULL));
    }
  }

  /// The fact to report: every payload that is left is let go first. A `Lost` fact keeps nothing
  /// of what the turn worked, and is given what was said and whether this member blamed its item;
  /// any other fact (such as `Recovered`) keeps what the last item that was worked is filed under
  /// in `worked`, for the loop to hand to its intake at the turn's end.
  fn report(&mut self, mut fact: Fact) -> Unsealed {
    if let Fact::Lost { reason, blamed, .. } = &mut fact {
      self.let_go_of_places(None);
      *reason = self.reason.clone();
      // The ledger names a blame wherever it settles one item `Blamed`: it is this member's only
      // where that settle found the claim.
      *blamed = mem::take(&mut self.blamed);
    } else {
      self.let_go_keeping_last();
    }
    let batch = if mem::take(&mut self.explain) {
      self.lost.clone()
    } else {
      None
    };
    Unsealed { fact, batch }
  }

  /// Nothing is left of the turn: where every entry was refused, the flush their marks called for
  /// is polled now; every payload left is let go, and so is a fault that no claim took. What the
  /// last item that was worked is filed under is kept in `worked`, for the loop to hand to its
  /// intake; where a non-loss `report` already let the payloads go, no place is left and `worked`
  /// stands as it put it.
  fn done(&mut self, heartbeat: &Heartbeat, beat: &Beat) -> Ran {
    let fenced = mem::take(&mut self.marked)
      && flush_once::<G::Origin, O, D>(
        self.shares.way(self.member),
        heartbeat,
        beat,
        &mut self.caught,
      )
      .is_err();
    self.let_go_keeping_last();
    if let Some(fault) = self.fault.take() {
      let_go(fault, CallbackKind::Drop, &mut self.caught);
    }
    self.quarantined.clear();
    self.blame = None;
    self.blamed = false;
    self.loss = None;
    self.reason = Utf8Bytes::new();
    self.explain = false;
    self.lost = None;
    self.kind = TurnKind::Fresh;
    self.second = false;
    if fenced { Ran::Fenced } else { Ran::Done }
  }

  /// Lets one payload go, and the member's copy of its origin, each under a catch of its own.
  fn let_go_of(&mut self, place: Place<I, G::Origin>) {
    let Place { item, filed } = place;
    let_go(item, CallbackKind::Drop, &mut self.caught);
    filed.let_go(&mut self.caught);
  }

  /// Lets every payload that is left go, and keeps what the last item among them was filed under
  /// in `worked`, for the loop to hand to its intake at the turn's end: an item that was refused
  /// has left its place, and each one that is left was lent to a call that returned. Where no
  /// place holds an item, `worked` is left as it is.
  fn let_go_keeping_last(&mut self) {
    let last = self.places.iter().rposition(Option::is_some);
    if let Some(filed) = self.let_go_of_places(last) {
      let before = self.worked.replace(filed);
      debug_assert!(before.is_none(), "the loop takes it at each turn's end");
    }
  }

  /// Lets every payload that is left go, and the member's copy of its origin, each under a catch of
  /// its own; but what the item at `keep` was filed under is answered.
  fn let_go_of_places(&mut self, keep: Option<usize>) -> Option<Filed<G::Origin>> {
    let mut kept = None;
    for (at, place) in self.places.drain(..).enumerate() {
      let Some(Place { item, filed }) = place else {
        continue;
      };
      let_go(item, CallbackKind::Drop, &mut self.caught);
      if keep == Some(at) {
        kept = Some(filed);
      } else {
        filed.let_go(&mut self.caught);
      }
    }
    kept
  }
}

impl<I, G: Claim, D, O> Drop for Hands<I, G, D, O> {
  /// Never unwinds: what the hands still hold of a caller's is let go, each under a catch, with
  /// nobody to tell. Their shares let go of what they hold in their own drop.
  fn drop(&mut self) {
    for Place { item, filed } in self.places.drain(..).flatten() {
      discard(item);
      discard(filed.origin);
    }
    self.items.drain(..).for_each(discard);
    for filed in self.filed.drain(..) {
      discard(filed.origin);
    }
    if let Some(fault) = self.fault.take() {
      discard(fault);
    }
    if let Some(payload) = self.panic.take() {
      dispose(payload);
    }
    for caught in self.caught.drain(..) {
      dispose(caught.into_payload());
    }
  }
}

/// What the hands hold in the place of their member's sender once they let it go, and what a keyed
/// team's hold from the start: it sends nothing, and hands each suspect back as a closed channel
/// does.
pub(crate) struct Nowhere;

impl<I, G: Claim> Suspects<I, G> for Nowhere {
  fn resend(&self, envelope: Envelope<I, G>) -> Result<(), Unsent<I, G>> {
    Err(Unsent {
      envelope,
      full: false,
    })
  }
}

/// A turn's doors, whose caught panics go to their hands when the doors are dropped, and so does
/// what their settles left to be finished: an unwind out of the body's call keeps them too.
#[cfg(test)]
struct Drained<'a, 't, G: Claim, D> {
  doors: MemberDoors<'t, G, D>,
  into: &'a mut Vec<Caught>,
  after: &'a mut After<G::Origin>,
  cause: &'a mut Option<Displacement>,
}

#[cfg(test)]
impl<G: Claim, D> Drop for Drained<'_, '_, G, D> {
  fn drop(&mut self) {
    self.into.append(&mut self.doors.caught());
    self.after.join(self.doors.after());
    if let Some(cause) = self.doors.cause.take() {
      note(self.cause, cause);
    }
  }
}

/// Notes `why` as what a turn's stream is interrupted for: the first cause stands.
pub(super) fn note(cause: &mut Option<Displacement>, why: Displacement) {
  cause.get_or_insert(why);
}

/// How a member finishes what an act of its team's table left, at a boundary of its own and at a
/// loss.
///
/// A mark is told on the member's clone, taken out for an act that names no item: the item that
/// the clone's last act named was another one, and may be of another stream. Where the cell holds
/// no clone, or is closed, the mark is owed to the team, and the flusher is woken. The claims that
/// were handed over are worked off here, until the member's heartbeat meets its fence: the flusher
/// was woken as they were handed, and has the rest.
pub(super) struct OnMember<'a, G: Claim, D, O> {
  way: Downward<'a, D, G::Origin>,
  lends: &'a LateLends<G>,
  heartbeat: &'a Heartbeat,
  beat: &'a Beat,
  caught: &'a mut Vec<Caught>,
  output: PhantomData<fn() -> O>,
}

impl<G: Claim, D: Downstream<G::Origin, O>, O> Acts<G> for OnMember<'_, G, D, O> {
  fn tell(&mut self, owed: Owed<G::Origin>) {
    held_mark::<G::Origin, O, D>(self.way, owed, self.caught);
  }

  fn help(&mut self, handed: usize) {
    let (lends, record) = (self.lends, self.way.record);
    work_off(self, lends, &record.tally, handed);
  }

  fn spend(&mut self, spent: Spent) {
    spent.let_go(self.caught);
  }

  fn caught(&mut self) -> &mut Vec<Caught> {
    self.caught
  }

  /// Each lend is a sign of life, as an answer is: many of them are no silence.
  fn goes_on(&mut self) -> bool {
    self.heartbeat.progress(self.beat).is_ok()
  }
}
