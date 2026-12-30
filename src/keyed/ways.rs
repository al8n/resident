//! What a keyed team's supervisor's driver does of its team's streams: over the stream table, and
//! its lists.

use core::{any::Any, convert::Infallible, marker::PhantomData, task::Waker};
use std::sync::Arc as StdArc;

use hybrid_array::ArraySize;

use crate::{
  Claim, Member, Reassignment, Stopping, Unanswered,
  acts::Acts,
  after::{After, Each, One, Spent, Wakes},
  between::{Between, Lifts, Straight},
  catch::Caught,
  intake::Intake,
  keyed::{Mobility, intake::KeyedIntake, intake::KeyedSeed, intake::Table},
  lists::Left,
  member::Nowhere,
  pooled::Suspects,
  record::Record,
  sync::{Arc, lock},
  table::Fates,
  ways::{Doing, Ends, Ways},
};

/// Shared stream table held by keyed team ways.
type SharedKeyedTable<K, C, I, G, S, M, N, B = Straight> = StdArc<Table<K, C, I, G, S, M, N, B>>;

/// A keyed team's ways: its stream table. `S` is a stream's state, and `M` whether it moves; `B`
/// stands between a stream's queue and its turns, and `J` is how its members take their turns.
pub(crate) struct Keyed<
  K,
  C,
  I,
  G: Claim,
  S,
  M: Mobility<S>,
  N: ArraySize,
  B: Between = Straight,
  J = KeyedIntake<K, C, I, G, S, M, N>,
> {
  table: SharedKeyedTable<K, C, I, G, S, M, N, B>,
  /// The team's record, which holds the outcome that its producers are refused with.
  record: Arc<Record>,
  intake: PhantomData<fn() -> J>,
}

impl<K, C, I, G: Claim, S, M: Mobility<S>, N: ArraySize, B: Between, J>
  Keyed<K, C, I, G, S, M, N, B, J>
{
  /// The ways of the team whose streams are `table`'s, and whose refusals `record` keeps.
  pub(crate) const fn new(
    table: SharedKeyedTable<K, C, I, G, S, M, N, B>,
    record: Arc<Record>,
  ) -> Self {
    Self {
      table,
      record,
      intake: PhantomData,
    }
  }
}

impl<K, C, I, G, S, M, N, B, J> Ways for Keyed<K, C, I, G, S, M, N, B, J>
where
  K: Eq + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim,
  S: Default + 'static,
  M: Mobility<S>,
  N: ArraySize,
  B: Lifts<I, G> + 'static,
  J: Intake<Item = I, Claim = G, Seed = KeyedSeed<K, C, I, G, S, M, N, B>>,
{
  type Item = I;
  type Claim = G;
  /// None: a member's place is its seat in the lists.
  type Cells = ();
  type Intake = J;

  fn cells(&self) {}

  fn seed(&self, _cells: &Arc<()>, member: Member) -> KeyedSeed<K, C, I, G, S, M, N, B> {
    KeyedSeed {
      me: member,
      table: StdArc::clone(&self.table),
    }
  }

  /// Nowhere: a stream's turn has one item, and its loss blames that item, so none is a suspect.
  fn suspects(&self) -> Box<dyn Suspects<I, G> + Send> {
    Box::new(Nowhere)
  }

  /// The member's seat first, and then its place in the table: a stream that is placed on it from
  /// then on finds the seat to be listed at.
  fn enlist(&self, _cells: &(), member: Member, waker: &Waker, acts: Doing<'_, Self>) {
    let wakes = self.table.lists.open(member, waker.clone());
    wakes.wake(acts.caught());
    lock(&self.table.streams).enlisted(member);
  }

  fn pass_over(&self, _cells: &(), member: Member, acts: Doing<'_, Self>) -> Option<Reassignment> {
    let wakes = self.table.lists.pass_over(member);
    wakes.wake(acts.caught());
    // What it holds needs no name here: a stream whose state is out keeps its member.
    let (reassigned, after) = self.table.act(
      |streams| streams.passed_over(member, None),
      Fates::Own,
      acts.caught(),
    );
    after.finish(acts);
    Some(reassigned)
  }

  /// The lists and the table hear of it both, always, and the lists first: from then on the member
  /// picks nothing.
  ///
  /// The wakes that the lists answer are made whatever the outcome is, and before anything else is
  /// done. The leaver's own is among them, where it waited in the line: nothing that this team
  /// closes would wake that wait.
  fn depart(
    &self,
    _cells: &(),
    member: Member,
    outcome: Option<&Unanswered<Infallible>>,
    acts: Doing<'_, Self>,
  ) -> Option<Reassignment> {
    let Left {
      holding,
      rows,
      wakes,
    } = self.table.lists.leave(member);
    wakes.wake(acts.caught());
    let dropped = Unanswered::Dropped;
    let outcome = outcome.unwrap_or(&dropped);
    let (reassigned, mut after) = self.table.act(
      |streams| {
        let hold = holding
          .as_ref()
          .and_then(|(stream, ticket)| stream.hold_of(member, *ticket));
        streams.left(member, hold, outcome)
      },
      Fates::Own,
      acts.caught(),
    );
    if let Some((stream, _)) = holding {
      let (ending, wakes) = stream.departed(member);
      wakes.wake(acts.caught());
      after.endings.extend(ending);
      after.spent.push(One(stream));
    }
    if !rows.is_empty() {
      after.spent.push(Each(rows));
    }
    after.finish(acts);
    Some(reassigned)
  }

  /// Nothing: a member reads its seat gone, or its downstream cell closed.
  fn shut(&self, _cells: &(), _caught: &mut Vec<Caught>) {}

  /// From here on every item is refused, and what is queued is still worked. Each stream's queue is
  /// closed, and then counted in with its total, which is final by then. A stream that is spent by
  /// that ends, where one of its key waits behind it: a permit that is still out would keep it in
  /// front for ever. One that a member has in hand by then has its state, and ends with its
  /// `finish`; or its turn interrupts it. And once the lists hear that the team is closing, they end
  /// with the last stream that has work.
  fn close(&self, _payloads: &mut Vec<Box<dyn Any + Send>>, acts: Doing<'_, Self>) {
    let aborting = Unanswered::Stopped(Stopping::Aborting);
    self.record.refuse_where_none(aborting.clone());
    let outcome = self.record.refusal().unwrap_or(aborting);
    let streams = lock(&self.table.streams).closing(outcome);
    let mut after = After::default();
    let mut wakes = Wakes::none();
    for stream in &streams {
      stream.queue().close(acts.caught());
      // With no late marks to owe a fate to, the flusher is owed nothing.
      let (_, woken) = stream.counted_in(stream.queue().total(), None, &mut after);
      wakes.join(woken);
    }
    for stream in streams.iter().filter(|stream| stream.is_spent()) {
      let id = stream.id();
      let ((), more) = self.table.act(
        |streams| ((), streams.finished(id, None)),
        Fates::Own,
        acts.caught(),
      );
      after.join(more);
    }
    wakes.join(self.table.lists.closing());
    wakes.wake(acts.caught());
    if !streams.is_empty() {
      after.spent.push(Each(streams));
    }
    after.finish(acts);
  }

  fn sweep(&self, outcome: &Unanswered<Infallible>, acts: Doing<'_, Self>) {
    let ((), after) = self.table.act(
      |streams| ((), streams.swept(outcome.clone())),
      Fates::Own,
      acts.caught(),
    );
    after.finish(acts);
    let (rows, wakes) = self.table.lists.close();
    wakes.wake(acts.caught());
    spend_each(rows, acts);
  }

  /// The table is swept, and every seat goes: a producer may hold the table for long after, and
  /// would keep each state that rests in it, and what each member had picked.
  fn abandon(&self, acts: Doing<'_, Self>) {
    self.sweep(&Unanswered::Stopped(Stopping::Aborting), acts);
    spend_each(self.table.lists.empty(), acts);
  }

  fn end(self) -> Ends {
    let Self { table, .. } = self;
    Ends {
      channel: Spent::default(),
      last: Box::new(table),
    }
  }
}

/// `entries` go last, where there are any.
fn spend_each<G: Claim, E: Send + 'static>(entries: Vec<E>, acts: &mut dyn Acts<G>) {
  if !entries.is_empty() {
    let mut spent = Spent::default();
    spent.push(Each(entries));
    acts.spend(spent);
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
