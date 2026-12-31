use core::{
  pin::pin,
  sync::atomic::Ordering,
  task::{Context, Waker},
};
use std::{sync::Mutex, task::Wake};

use super::*;
use crate::{
  after::One,
  fixtures::{
    self, Counter, DropsWith, Item, Log,
    table::{
      A, B, Marble, Stream, Team, at, checked_in, counted_in, gone, member, settle_and_tell, tell,
      wake,
    },
  },
  park::park_on,
};

std::thread_local! {
  /// A law's hook, which every count of a stream runs on this thread, last in its hold.
  static AT_THE_COUNT: core::cell::RefCell<Option<Box<dyn FnMut()>>> =
    const { core::cell::RefCell::new(None) };
}

/// From now on `hook` runs, on this thread, last in the hold of each stream's count. It takes no
/// lock but the late marks', which comes last.
pub(crate) fn at_the_count(hook: impl FnMut() + 'static) {
  AT_THE_COUNT.with(|place| *place.borrow_mut() = Some(Box::new(hook)));
}

/// Runs the law's hook, where one is set on this thread.
pub(super) fn counting_in() {
  AT_THE_COUNT.with(|place| {
    if let Some(hook) = place.borrow_mut().as_mut() {
      hook();
    }
  });
}

/// The key of most laws' stream.
const K: u8 = 1;

/// A stream of A's, of which A works its first item, with no state yet; and, of the same stream,
/// `more` items committed behind it. `ends`: the last of them ends the stream.
fn worked(team: &Team<()>, more: usize, ends: bool) -> Stream<()> {
  let stream = team.reserve(K, ends && more == 0, Some(A));
  wake(stream.committed());
  for left in (0..more).rev() {
    team.reserve(K, ends && left == 0, None);
    wake(stream.committed());
  }
  let (picked, ticket, own) = team.look(A).expect("A's stream is listed with it");
  assert!(own && picked.id() == stream.id());
  assert!(team.works(&stream, A, ticket).is_none());
  stream
}

/// A stream of A's in a team that stops gracefully: its one item was worked and told, its state
/// rests, and its queue is counted in. And how many times that state was dropped.
fn at_rest(team: &Team<()>) -> (Stream<()>, Arc<core::sync::atomic::AtomicUsize>) {
  let stream = worked(team, 0, false);
  assert!(settle_and_tell(&stream, at(0, false), OutcomeKind::Answered, true).is_none());
  let (marble, drops) = Marble::new();
  assert!(!checked_in(stream.check_in(A, Some(marble), false)).0);
  let (ending, wakes) = counted_in(&stream, 1);
  assert!(ending.is_none());
  wake(wakes);
  wake(team.lists.closing());
  (stream, drops)
}

/// `me` checks `stream` out for its `finish`: the state.
fn finishes(stream: &Stream<()>, me: Member, ticket: Ticket) -> Marble {
  let (checked, _, wakes) = stream.check_out(me, ticket);
  wake(wakes);
  match checked {
    Checked::Finish(state) => state,
    Checked::Stale | Checked::Skip | Checked::Drop(_) | Checked::Work(_) => {
      panic!("its finish is owed")
    }
  }
}

/// What an ending says: the ordinal of the item that names it, and the fate.
fn told(ending: Option<Ending<u8>>) -> Option<(u8, Fate)> {
  ending.map(|ending| {
    assert_eq!(u64::from(ending.origin), ending.at.ordinal);
    (ending.origin, ending.fate)
  })
}

#[test]
fn a_stale_ticket_takes_nothing_and_writes_nothing() {
  let team = Team::new();
  let stream = team.reserve(K, false, Some(A));
  wake(stream.committed());
  let (_, stale, _) = team.look(A).expect("A's stream is listed with it");
  // A does not run: the stream is handed off, and listed again under a ticket of its own.
  team.pass(A);
  let listing = stream.listing();
  assert!(listing.is_some_and(|(ticket, to)| ticket != stale && to.is_none()));
  let (checked, _, wakes) = stream.check_out(A, stale);
  assert!(matches!(checked, Checked::Stale));
  assert!(wakes.is_none());
  assert_eq!(stream.listing(), listing);
  assert_eq!(stream.queued(), 1);
  let (_, ticket, own) = team
    .look(B)
    .expect("the stream is listed for whoever is free");
  assert!(!own && team.assign(&stream, B));
  assert!(team.works(&stream, B, ticket).is_none());
  team.finish();
}

#[test]
fn a_drop_that_came_to_nothing_is_never_owed_again() {
  let team = Team::new();
  let stream = worked(&team, 0, false);
  let deferred = lock(&team.streams).interrupt(stream.id(), Displacement::Withdrawn, Some(A));
  assert_eq!(deferred.actions.len(), 1);
  // On another thread the state's drop was told, and the stream left the table, before this run
  // reached its first step.
  wake(gone(&stream));
  let (rests, wakes) = stream.close_with(lost_way(), Dropper::Member(A));
  assert!(rests.is_none() && wakes.is_none());
  let (ending, wakes) = counted_in(&stream, 1);
  assert!(ending.is_none());
  wake(wakes);
  wake(stream.swept());
  wake(team.lists.closing());
  assert!(team.lists.has_ended());
  team.finish();
}

/// What a law closes a stream with.
fn lost_way() -> Unanswered<Infallible> {
  Unanswered::Displaced(Displacement::Withdrawn)
}

#[test]
fn two_runs_of_one_close_tell_one_fate_after_every_mark() {
  let team = Team::new();
  let stream = team.reserve(K, false, None);
  wake(stream.committed());
  for _ in 0..2 {
    team.reserve(K, false, None);
    wake(stream.committed());
  }
  let deferred = lock(&team.streams).interrupt(stream.id(), Displacement::Withdrawn, None);
  assert_eq!(deferred.actions.len(), 1);
  // One run drains the three items; and before it told any, the other, a sweep's, runs too.
  for state in [Dropper::Nobody, Dropper::Sweep] {
    let (rests, wakes) = stream.close_with(lost_way(), state);
    assert!(rests.is_none() && wakes.is_none());
    let (ending, wakes) = counted_in(&stream, 3);
    assert!(ending.is_none());
    wake(wakes);
  }
  wake(stream.swept());
  let fates = [0, 1, 2].map(|ordinal| {
    told(settle_and_tell(
      &stream,
      at(ordinal, false),
      OutcomeKind::Displaced,
      false,
    ))
  });
  let given_up = Fate::GivenUp(OutcomeKind::Displaced);
  assert_eq!(fates, [None, None, Some((0, given_up))]);
  team.finish();
}

/// The next generation at B's place, enlisted with a waker that counts.
fn counted_successor(team: &Team<()>) -> (Member, Arc<Counter>) {
  let next = member(1, 1);
  let (counter, waker) = Counter::waker();
  team.reclaim(B);
  team.enlist(next, waker);
  (next, counter)
}

/// A sweep closes `stream`, whose first close has run, and whose state's drop is owed to A, which
/// has the state out. It is the last stream that keeps a stopping team, and a member waits, whose
/// wakes `counter` counts: the sweep's close ends the lists, and wakes that member once. A's
/// check-in then wakes nobody.
fn swept_while_out(team: &Team<()>, stream: &Stream<()>, counter: &Counter) {
  assert!(!team.lists.has_ended());
  assert_eq!(counter.wakes(), 0);
  let aborting = Unanswered::Stopped(crate::Stopping::Aborting);
  let (rests, wakes) = stream.close_with(aborting, Dropper::Sweep);
  assert!(rests.is_none());
  wake(wakes);
  assert!(team.lists.has_ended());
  assert_eq!(counter.wakes(), 1);
  assert!(checked_in(stream.check_in(A, None, false)).0);
  assert_eq!(counter.wakes(), 1);
}

#[test]
fn a_sweep_in_a_closed_streams_turn_wakes_the_member_that_waits() {
  let team = Team::new();
  let (waiting, counter) = counted_successor(&team);
  assert!(team.look(waiting).is_none());
  let stream = worked(&team, 0, false);
  // A graceful stop, while A works the item.
  let (ending, wakes) = counted_in(&stream, 1);
  assert!(ending.is_none());
  wake(wakes);
  wake(team.lists.closing());
  assert!(team.interrupt(&stream, None).rests.is_empty());
  swept_while_out(&team, &stream, &counter);
  team.finish();
}

#[test]
fn a_sweep_in_a_drop_turn_wakes_the_member_that_waits() {
  let team = Team::new();
  let (waiting, counter) = counted_successor(&team);
  let stream = worked(&team, 0, false);
  let (marble, drops) = Marble::new();
  assert!(!checked_in(stream.check_in(A, Some(marble), false)).0);
  assert!(team.interrupt(&stream, None).rests.is_empty());
  // A picks the closed stream, whose state rests, and drops that state.
  let (_, ticket, _) = team.look(A).expect("the state's drop is listed");
  let (checked, _, wakes) = stream.check_out(A, ticket);
  wake(wakes);
  let Checked::Drop(Some(state)) = checked else {
    panic!("the state is A's to drop");
  };
  drop(state);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  assert!(team.look(waiting).is_none());
  wake(team.lists.closing());
  swept_while_out(&team, &stream, &counter);
  team.finish();
}

/// A's stream of two items: A works both, which read `kinds`, and the second ends it. The fate that
/// comes, once the second one's turn ends.
fn fate_of(kinds: [OutcomeKind; 2]) -> Option<(u8, Fate)> {
  let team = Team::new();
  let stream = worked(&team, 1, true);
  assert!(settle_and_tell(&stream, at(0, false), kinds[0], true).is_none());
  assert!(!checked_in(stream.check_in(A, None, false)).0);
  let (_, ticket, _) = team.look(A).expect("the second item is listed with A");
  assert!(team.works(&stream, A, ticket).is_none());
  // The table hears of a stream's last item, in the turn of the member that works it.
  assert_eq!(
    stream.settles(at(1, true), kinds[1], true),
    Some((true, Some(A)))
  );
  assert!(team.settled(&stream, true, Some(A)).endings.is_empty());
  assert!(tell(&stream, at(1, true), true).is_none());
  let (closed, rests, ending) = checked_in(stream.check_in(A, None, false));
  assert!(closed && rests.is_none());
  assert!(team.ended(&stream, A).endings.is_empty());
  team.finish();
  told(ending)
}

#[test]
fn a_stream_is_whole_only_where_nothing_of_a_turn_went_unanswered() {
  use crate::OutcomeKind::{Answered, Faulted, Forgotten};

  assert_eq!(fate_of([Answered, Answered]), Some((1, Fate::Whole)));
  for (kinds, first) in [
    ([Forgotten, Answered], Forgotten),
    ([Answered, Forgotten], Forgotten),
    ([Faulted, Forgotten], Faulted),
  ] {
    assert_eq!(fate_of(kinds), Some((1, Fate::GivenUp(first))));
  }
}

#[test]
fn a_drained_item_names_no_fate() {
  let team = Team::new();
  let stream = worked(&team, 0, false);
  // A second reserve ends the stream; and an item reserved before it is sent after it.
  team.reserve(K, false, None);
  assert!(settle_and_tell(&stream, at(0, false), OutcomeKind::Answered, true).is_none());
  assert!(!checked_in(stream.check_in(A, None, false)).0);
  team.reserve(K, true, None);
  wake(stream.committed());
  let (_, ticket, _) = team.look(A).expect("the last item is listed with A");
  assert!(team.works(&stream, A, ticket).is_none());
  wake(stream.committed());
  assert!(
    stream
      .settles(at(1, true), OutcomeKind::Answered, true)
      .is_some()
  );
  team.settled(&stream, true, Some(A));
  assert!(tell(&stream, at(1, true), true).is_none());
  let (closed, _, ending) = checked_in(stream.check_in(A, None, false));
  assert!(closed && ending.is_none());
  // The late item was drained. It names neither the fate nor its parent.
  let ending = settle_and_tell(&stream, at(2, false), OutcomeKind::Displaced, false);
  assert_eq!(told(ending), Some((1, Fate::Whole)));
  team.ended(&stream, A);
  team.finish();
}

#[test]
fn the_fates_parent_is_the_counted_item_of_the_greatest_ordinal() {
  // Each mark, in the order it is told: its item's ordinal, and whether the item came to a turn.
  for (marks, parent) in [
    ([(0, true), (1, true), (2, true)], 2),
    ([(1, true), (0, true), (2, false)], 1),
    ([(2, false), (0, true), (1, false)], 0),
    ([(1, false), (2, false), (0, false)], 1),
  ] {
    let team = Team::new();
    let stream = team.reserve(K, false, None);
    wake(stream.committed());
    for _ in 0..2 {
      team.reserve(K, false, None);
      wake(stream.committed());
    }
    assert!(team.interrupt(&stream, None).endings.is_empty());
    let fates = marks.map(|(ordinal, counts)| {
      let place = at(ordinal, false);
      told(settle_and_tell(
        &stream,
        place,
        OutcomeKind::Displaced,
        counts,
      ))
    });
    let given_up = Fate::GivenUp(OutcomeKind::Displaced);
    assert_eq!(fates, [None, None, Some((parent, given_up))]);
    team.finish();
  }
}

#[test]
fn a_stream_that_settled_no_item_has_no_fate() {
  let team = Team::new();
  let stream = team.reserve(K, false, None);
  assert!(stream.unsent(false));
  assert!(team.dropped(&stream, false).endings.is_empty());
  assert!(stream.is_closed());
  assert_eq!(team.closes_of(&stream), 1);
  team.finish();
}

#[test]
fn a_turn_holds_its_streams_fate() {
  let team = Team::new();
  let stream = worked(&team, 0, true);
  assert!(
    stream
      .settles(at(0, true), OutcomeKind::Answered, true)
      .is_some()
  );
  assert!(team.settled(&stream, true, Some(A)).endings.is_empty());
  assert!(tell(&stream, at(0, true), true).is_none());
  // The turn gives the stream up, after its last item was answered.
  let (closed, _, ending) = checked_in(stream.check_in(A, None, true));
  assert!(closed);
  let given_up = Fate::GivenUp(OutcomeKind::Displaced);
  assert_eq!(told(ending), Some((0, given_up)));
  team.ended(&stream, A);
  team.finish();
}

#[test]
fn a_departure_ends_the_turn_it_holds() {
  let team = Team::new();
  let stream = worked(&team, 0, false);
  assert!(team.reclaim(A).endings.is_empty());
  assert!(stream.is_closed());
  let ending = settle_and_tell(&stream, at(0, false), OutcomeKind::Blamed, true);
  let blamed = Fate::GivenUp(OutcomeKind::Blamed);
  assert_eq!(told(ending), Some((0, blamed)));
  // The member comes back late: it changes nothing, and is told no fate again.
  let (closed, _, ending) = checked_in(stream.check_in(A, None, false));
  assert!(closed && ending.is_none());
  team.finish();
}

#[test]
fn a_checked_in_state_comes_back_from_a_closed_entry() {
  let team = Team::new();
  let stream = worked(&team, 0, false);
  assert!(team.interrupt(&stream, None).rests.is_empty());
  let (marble, drops) = Marble::new();
  let (closed, rests, _) = checked_in(stream.check_in(A, Some(marble), false));
  assert!(closed && rests.is_some());
  assert!(!stream.holds_a_state());
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  drop(rests);
  team.ended(&stream, A);
  wake(team.lists.closing());
  assert!(team.lists.has_ended());
  team.finish();
}

#[test]
fn a_state_at_rest_is_dropped_by_whoever_is_free() {
  let team = Team::new();
  let stream = worked(&team, 0, false);
  let (marble, drops) = Marble::new();
  assert!(!checked_in(stream.check_in(A, Some(marble), false)).0);
  assert!(team.interrupt(&stream, None).rests.is_empty());
  wake(team.lists.closing());
  assert!(!team.lists.has_ended());
  let (picked, ticket, own) = team.look(B).expect("the state's drop is listed");
  assert!(!own && picked.id() == stream.id());
  let (checked, _, wakes) = stream.check_out(B, ticket);
  wake(wakes);
  let Checked::Drop(Some(state)) = checked else {
    panic!("the state is B's to drop");
  };
  let (closed, rests, ending) = checked_in(stream.check_in(B, Some(state), false));
  assert!(closed && ending.is_none());
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  drop(rests);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  // The table hears of it, and nothing keeps the team any more.
  team.ended(&stream, B);
  assert!(team.lists.has_ended());
  team.finish();
}

/// A waker that panics where it is woken.
struct Panics;

impl Panics {
  fn waker() -> Waker {
    Waker::from(Arc::new(Self))
  }
}

impl Wake for Panics {
  fn wake(self: Arc<Self>) {
    panic!("a waker that panics");
  }
}

#[test]
fn each_wake_and_each_wakers_drop_is_made_under_a_catch() {
  let (counter, waker) = Counter::waker();
  let mut wakes = Wakes::none();
  wakes.push(Panics::waker());
  wakes.push(DropsWith::waker(|| {
    // Never in a drop that an unwind runs.
    if !std::thread::panicking() {
      panic!("a waker whose drop panics");
    }
  }));
  wakes.push(waker);
  let mut caught = Vec::new();
  wakes.wake(&mut caught);
  assert_eq!(counter.wakes(), 1);
  assert_eq!(caught.len(), 2);
  assert!(
    caught
      .iter()
      .all(|caught| caught.call == CallbackKind::Waker)
  );
  assert_eq!(Arc::strong_count(&counter), 1);
}

#[test]
fn what_an_act_lets_go_last_goes_each_under_a_catch() {
  let shattering = || {
    let (marble, drops) = Marble::new();
    (marble.that_shatters(), drops)
  };
  for told in [true, false] {
    let [(first, first_drops), (second, second_drops)] = [(); 2].map(|()| shattering());
    let mut spent = Spent::default();
    spent.push(One(first));
    spent.push(One(second));
    let mut caught = Vec::new();
    if told {
      spent.let_go(&mut caught);
    } else {
      drop(spent);
    }
    assert_eq!(caught.len(), if told { 2 } else { 0 });
    assert_eq!(first_drops.load(Ordering::SeqCst), 1);
    assert_eq!(second_drops.load(Ordering::SeqCst), 1);
  }
}

#[test]
fn an_after_that_goes_untold_lets_each_origin_go_under_a_catch() {
  let marbles = [(); 2].map(|()| Marble::new());
  let (origins, drops): (Vec<_>, Vec<_>) = marbles.into_iter().unzip();
  let after = After {
    endings: origins
      .into_iter()
      .map(|origin| Ending {
        origin: origin.that_shatters(),
        at: at(0, false),
        fate: Fate::Whole,
      })
      .collect(),
    handed: 0,
    spent: Spent::default(),
  };
  drop(after);
  for drops in drops {
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }
}

#[test]
fn an_entry_that_goes_lets_its_state_go_under_a_catch() {
  let team = Team::new();
  let stream = worked(&team, 0, false);
  let (marble, drops) = Marble::new();
  let marble = marble.that_shatters();
  assert!(!checked_in(stream.check_in(A, Some(marble), false)).0);
  assert!(stream.holds_a_state());
  team.finish();
  drop(team);
  assert_eq!(Arc::strong_count(&stream), 1);
  // The closure owns the stream's last handle alone.
  assert!(catch_unwind(AssertUnwindSafe(move || drop(stream))).is_ok());
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

/// A table that keeps what it hears.
#[derive(Default)]
struct Ear(Mutex<Vec<(StreamId, bool, Option<Member>)>>);

impl Hears<u8> for Ear {
  fn settled(
    &self,
    id: StreamId,
    last: bool,
    by: Option<Member>,
    _: &mut Vec<Caught>,
  ) -> After<u8> {
    self
      .0
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .push((id, last, by));
    After {
      endings: Vec::new(),
      handed: 1,
      spent: Spent::default(),
    }
  }

  fn dropped(&self, _: StreamId, _: bool, _: &mut Vec<Caught>) {
    panic!("no reserve goes unsent");
  }

  fn refused(&self, _: StreamId, _: Displacement, _: &mut Vec<Caught>) {
    panic!("no item is refused");
  }
}

#[test]
fn a_settle_tells_the_table_where_it_must_hear() {
  let ear = Arc::new(Ear::default());
  let heard = || {
    let mut heard = ear.0.lock().unwrap_or_else(PoisonError::into_inner);
    mem::take(&mut *heard)
  };
  let weak = Arc::downgrade(&ear);
  let team = Team::heard_by(weak);
  let stream = worked(&team, 1, true);
  let settling = |place| stream.settling(place, OutcomeKind::Answered, true, &mut Vec::new());
  assert_eq!(settling(at(0, false)).handed, 0);
  assert!(heard().is_empty());
  assert_eq!(settling(at(1, true)).handed, 1);
  assert_eq!(heard(), [(stream.id(), true, Some(A))]);
  team.finish();
}

#[test]
fn a_queue_counts_every_item_that_it_took() {
  let log = Log::default();
  let queue = Queue::new(NonZeroUsize::MIN.saturating_add(2)).expect("a queue of three");
  let envelope = |id| Envelope::new(Item::new(id), fixtures::Ticket::new(id, &log).0);
  let [first, second, third] =
    [(); 3].map(|()| park_on(queue.reserve()).expect("the queue has room"));
  let mut caught = Vec::new();
  assert!(first.send(envelope(0)).is_ok());
  assert!(second.send(envelope(1)).is_ok());
  let mut popped = Vec::new();
  queue.pop(&mut popped, &mut caught);
  assert_eq!(popped.len(), 1);
  assert_eq!(popped[0].ordinal(), 0);
  queue.close(&mut caught);
  assert!(third.send(envelope(2)).is_err());
  let mut drained = Vec::new();
  queue.drain(&mut drained, &mut caught);
  assert_eq!(drained.len(), 1);
  assert_eq!(drained[0].ordinal(), 1);
  assert_eq!(queue.total(), 2);
  assert!(caught.is_empty());
}

#[test]
fn a_queue_wakes_its_producers_under_a_catch() {
  let log = Log::default();
  let panics = Panics::waker();
  for closes in [false, true] {
    // One item fills the queue, and a producer waits for room.
    let queue = Queue::new(NonZeroUsize::MIN).expect("a queue of one");
    let permit = park_on(queue.reserve()).expect("the queue has room");
    let envelope = Envelope::new(Item::new(0), fixtures::Ticket::new(0, &log).0);
    assert!(permit.send(envelope).is_ok());
    let mut waits = pin!(queue.reserve());
    assert!(
      waits
        .as_mut()
        .poll(&mut Context::from_waker(&panics))
        .is_pending()
    );
    let (mut items, mut caught) = (Vec::new(), Vec::new());
    if closes {
      queue.close(&mut caught);
      queue.drain(&mut items, &mut Vec::new());
    } else {
      queue.pop(&mut items, &mut caught);
    }
    assert_eq!(items.len(), 1);
    assert_eq!(caught.len(), 1);
    assert_eq!(caught[0].call, CallbackKind::Waker);
  }
}

#[test]
fn a_stream_at_rest_is_owed_one_finish() {
  let team = Team::new();
  let (stream, drops) = at_rest(&team);
  assert!(
    !team.lists.has_ended(),
    "the lists ended over a stream that is owed its finish"
  );
  let (picked, ticket, own) = team.look(A).expect("A's stream is listed for its finish");
  assert!(own && picked.id() == stream.id());
  let state = finishes(&stream, A, ticket);
  assert!(team.look(A).is_none(), "it is out, and is listed nowhere");
  assert!(!team.lists.has_ended());

  let (closed, rests, ending) = checked_in(stream.check_in(A, None, false));
  assert!(!closed && rests.is_none() && ending.is_none());
  assert!(team.lists.has_ended());
  assert_eq!(stream.listing(), None);
  drop(state);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  team.finish();
}

#[test]
fn a_stream_without_a_state_is_owed_none() {
  let team = Team::new();
  // Of one no item was ever committed; and the state of the other was never made.
  let idle = team.reserve(K, false, Some(A));
  let stateless = team.reserve(2, false, Some(A));
  wake(stateless.committed());
  let (_, ticket, _) = team.look(A).expect("the second is listed with its item");
  assert!(team.works(&stateless, A, ticket).is_none());
  assert!(!checked_in(stateless.check_in(A, None, false)).0);
  for (stream, total) in [(&idle, 0), (&stateless, 1)] {
    let (ending, wakes) = counted_in(stream, total);
    assert!(ending.is_none());
    wake(wakes);
  }
  wake(team.lists.closing());
  assert!(team.lists.has_ended());
  team.finish();
}

#[test]
fn a_passed_over_members_finish_goes_to_another() {
  let team = Team::new();
  let (stream, drops) = at_rest(&team);
  let Some((stale, Some(A))) = stream.listing() else {
    panic!("A's stream is listed for its finish");
  };
  // A was woken, and does not run.
  team.pass(A);
  let (_, ticket, own) = team
    .look(B)
    .expect("the stream is listed for whoever is free");
  assert!(!own && team.assign(&stream, B));
  drop(finishes(&stream, B, ticket));
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  let (checked, _, wakes) = stream.check_out(A, stale);
  assert!(matches!(checked, Checked::Stale));
  assert!(wakes.is_none());
  assert!(!checked_in(stream.check_in(B, None, false)).0);
  assert!(team.lists.has_ended());
  team.finish();
}

#[test]
fn a_finish_holds_its_streams_fate() {
  let team = Team::new();
  let (stream, _) = at_rest(&team);
  let (_, ticket, _) = team.look(A).expect("A's stream is listed for its finish");
  let state = finishes(&stream, A, ticket);
  // Its tail is on its way: the stream's end is told behind it.
  let ran = team.sweep();
  assert!(ran.rests.is_empty() && ran.endings.is_empty());
  let (closed, rests, ending) = checked_in(stream.check_in(A, None, false));
  assert!(closed && rests.is_none());
  assert_eq!(told(ending), Some((0, Fate::GivenUp(OutcomeKind::Stopped))));
  drop(state);
  team.finish();
}
