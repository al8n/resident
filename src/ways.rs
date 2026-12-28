//! How a team's supervisor's driver reaches its team's source of work: the seam between the driver
//! and its team's shape.
//!
//! The [`Driver`](crate::driver::Driver) is the same for every team. What a generation takes its
//! work from, what a reclaim tells of the member that left, and what a stop closes and sweeps, are
//! its [`Ways`]': a pooled team's are its channel's, and a keyed or pipelined team's its streams'
//! table's.

use core::{any::Any, convert::Infallible, task::Waker};

use fairlane::{Policy, Receiver};

use crate::{
  Claim, Member, Outcome, Reassignment, TeamLane, Unanswered,
  acts::Acts,
  cell::ReceiverCell,
  driver::Record,
  entry::{Each, One, Spent},
  intake::{Intake, PooledIntake, PooledSeed},
  member::Caught,
  pooled::{Band, Banded, Caps, Inlet, InletSender, Suspects},
  sync::Arc,
};

/// How the driver finishes what an act of its team's ways leaves.
pub(crate) type Doing<'a, W> = &'a mut dyn Acts<<W as Ways>::Claim>;

/// What the driver reaches of its team's source of work. The driver owns it.
pub(crate) trait Ways: Send + Sized + 'static {
  /// The payload of an item.
  type Item: Send + 'static;
  /// The claim of an item.
  type Claim: Claim;
  /// What one generation shares with the driver, beside the cells that every generation has.
  type Cells: Send + Sync + 'static;
  /// Where a member's turns come from.
  type Intake: Intake<Item = Self::Item, Claim = Self::Claim>;

  /// A generation's own cells, at its spawn.
  fn cells(&self) -> Self::Cells;

  /// What `member`'s intake is made from, over its generation's `cells`.
  fn seed(&self, cells: &Arc<Self::Cells>, member: Member) -> <Self::Intake as Intake>::Seed;

  /// Where a member sends a suspect again.
  fn suspects(&self) -> Box<dyn Suspects<Self::Item, Self::Claim> + Send>;

  /// `member`, which `waker` wakes, is about to be enlisted: work may be placed on it from now on.
  fn enlist(&self, cells: &Self::Cells, member: Member, waker: &Waker, acts: Doing<'_, Self>);

  /// `member` was woken, and does not run: what waits for it is passed on. Answers what became of
  /// its streams, where the team has them.
  fn pass_over(
    &self,
    cells: &Self::Cells,
    member: Member,
    acts: Doing<'_, Self>,
  ) -> Option<Reassignment>;

  /// `member` has left, with `outcome` for what it had in hand; none where it never served. Its
  /// claims are closed already, and none that the close answered is settled yet.
  fn depart(
    &self,
    cells: &Self::Cells,
    member: Member,
    outcome: Option<&Unanswered<Infallible>>,
    acts: Doing<'_, Self>,
  ) -> Option<Reassignment>;

  /// Closes a generation's own cells: no take comes back from them again.
  fn shut(&self, cells: &Self::Cells, caught: &mut Vec<Caught>);

  /// Nothing more comes in. Where no refusal is recorded yet, an aborting stop's is recorded first.
  /// What a waker panicked with, once it is told, goes into `payloads`.
  fn close(&self, payloads: &mut Vec<Box<dyn Any + Send>>, acts: Doing<'_, Self>);

  /// Settles whatever is queued with `outcome`, and tells each item's `settled`.
  fn sweep(&self, outcome: &Unanswered<Infallible>, acts: Doing<'_, Self>);

  /// The team's supervisor goes with no finish: what a team would keep for a member that never
  /// comes back goes now.
  fn abandon(&self, acts: Doing<'_, Self>);

  /// The team has ended.
  fn end(self) -> Ends;
}

/// What a team's ways leave at its end.
pub(crate) struct Ends {
  /// What goes first: the driver's own halves of the team's channel, where it has one.
  pub(crate) channel: Spent,
  /// What goes last: what the team's producers share.
  pub(crate) last: Box<dyn Any + Send>,
}

/// The driver's receiver on its team's channel.
type PoolReceiver<I, G, L, Y> = Receiver<Banded<I, G, L>, Band<L>, Y>;

/// A pooled team's ways: its channel, whose receiver each member's own cell holds a clone of.
pub(crate) struct Pool<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> {
  tx: InletSender<I, G, L, Y>,
  rx: PoolReceiver<I, G, L, Y>,
  caps: Arc<Caps<L>>,
  inlet: Arc<Inlet<I, G, L, Y>>,
  /// Counts what a sweep settles.
  record: Arc<Record>,
}

impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> Pool<I, G, L, Y> {
  /// The ways of a team whose channel's halves are `tx` and `rx`, whose live batch caps are `caps`,
  /// whose producers send through `inlet`, and whose words are `record`'s.
  pub(crate) const fn new(
    tx: InletSender<I, G, L, Y>,
    rx: PoolReceiver<I, G, L, Y>,
    caps: Arc<Caps<L>>,
    inlet: Arc<Inlet<I, G, L, Y>>,
    record: Arc<Record>,
  ) -> Self {
    Self {
      tx,
      rx,
      caps,
      inlet,
      record,
    }
  }
}

impl<I: Send + 'static, G: Claim, L: TeamLane, Y: Policy<Band<L>>> Ways for Pool<I, G, L, Y> {
  type Item = I;
  type Claim = G;
  type Cells = ReceiverCell<Banded<I, G, L>, Band<L>, Y>;
  type Intake = PooledIntake<I, G, L, Y>;

  fn cells(&self) -> Self::Cells {
    ReceiverCell::new()
  }

  fn seed(&self, cells: &Arc<Self::Cells>, _member: Member) -> PooledSeed<I, G, L, Y> {
    PooledSeed {
      receiver: Arc::clone(cells),
      caps: Arc::clone(&self.caps),
    }
  }

  fn suspects(&self) -> Box<dyn Suspects<I, G> + Send> {
    Box::new(self.tx.clone())
  }

  /// Fills the member's receiver cell. A receiver that the cell refuses goes last.
  fn enlist(&self, cells: &Self::Cells, _member: Member, _waker: &Waker, acts: Doing<'_, Self>) {
    if let Err(receiver) = cells.fill(self.rx.clone()) {
      let mut spent = Spent::default();
      spent.push(One(receiver));
      acts.spend(spent);
    }
  }

  /// The parked wait of the member's receiver cell is let go, and a fresh receiver rests in its
  /// place.
  fn pass_over(
    &self,
    cells: &Self::Cells,
    _member: Member,
    acts: Doing<'_, Self>,
  ) -> Option<Reassignment> {
    cells.pass_on(self.rx.clone(), acts.caught());
    None
  }

  /// Nothing: what a pooled member had in hand is its claims, and what is queued is the team's.
  fn depart(
    &self,
    _cells: &Self::Cells,
    _member: Member,
    _outcome: Option<&Unanswered<Infallible>>,
    _acts: Doing<'_, Self>,
  ) -> Option<Reassignment> {
    None
  }

  fn shut(&self, cells: &Self::Cells, caught: &mut Vec<Caught>) {
    cells.close(caught);
  }

  fn close(&self, payloads: &mut Vec<Box<dyn Any + Send>>, _acts: Doing<'_, Self>) {
    self.inlet.close(payloads);
  }

  /// Takes every item still queued in the channel, and settles each, which then tells its mark. The
  /// payloads, and the driver's own copies of the origins, go last.
  fn sweep(&self, outcome: &Unanswered<Infallible>, acts: Doing<'_, Self>) {
    let mut batch = Vec::new();
    crate::cell::sweep(&self.rx, &mut batch, acts.caught());
    let (mut origins, mut items) = (Vec::new(), Vec::new());
    for received in batch {
      let ordinal = received.ordinal();
      let (envelope, lane) = match received.into_item() {
        Banded::Work(lane, envelope) => (envelope, Some(lane)),
        Banded::Suspect(envelope) => (envelope, None),
        #[cfg(test)]
        Banded::Wake => continue,
      };
      let (item, mut claim, origin) = envelope.open();
      if let Some(lane) = lane {
        claim.receive(lane, ordinal);
      }
      let outcome = Outcome::Unanswered(outcome.cast());
      let (owed, after) = claim.settle_for_mark(outcome, &self.record.tally, true, acts.caught());
      acts.tell(owed);
      after.finish(acts);
      origins.push(origin);
      items.push(item);
    }
    if !items.is_empty() {
      let mut spent = Spent::default();
      spent.push(Each(origins));
      spent.push(Each(items));
      acts.spend(spent);
    }
  }

  /// Nothing: what is queued goes with the channel.
  fn abandon(&self, _acts: Doing<'_, Self>) {}

  fn end(self) -> Ends {
    let Self {
      tx,
      rx,
      caps: _,
      inlet,
      record: _,
    } = self;
    let mut channel = Spent::default();
    channel.push(One(tx));
    channel.push(One(rx));
    Ends {
      channel,
      last: Box::new(inlet),
    }
  }
}
