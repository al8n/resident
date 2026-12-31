use core::num::NonZeroU32;
use std::{
  collections::VecDeque,
  panic::{AssertUnwindSafe, catch_unwind},
  sync::{
    Arc, Weak,
    atomic::{AtomicUsize, Ordering},
  },
};

use proptest::prelude::*;
use typenum::{U1, U3};

use super::*;
use crate::{
  OutcomeKind,
  after::Position,
  entry::Checked,
  fixtures::{
    Counter, table::A, table::B, table::Marble, table::Ran, table::Stream, table::Team, table::at,
    table::checked_in, table::counted_in, table::member, table::settle_and_tell, table::tell,
  },
  policy::TeamClock,
  streams::{Hold, StreamId},
};

/// The lists of a team of two places, whose entries are numbers, with a seat for each member and a
/// count of each one's wakes.
struct Stand<N: ArraySize> {
  lists: Lists<u32, N>,
  a: Arc<Counter>,
  b: Arc<Counter>,
}

impl<N: ArraySize> Stand<N> {
  /// Each lane is owed service once it was passed over `limit` times.
  fn new(limit: u32, express: Array<bool, N>) -> Self {
    let policy = TeamPolicy::new(TeamClock::monotonic(), |_| NonZeroU32::new(limit), |_| None);
    let lists = Lists::new(2, policy, express);
    let (a, wakes_a) = Counter::waker();
    let (b, wakes_b) = Counter::waker();
    wake(lists.open(A, wakes_a));
    wake(lists.open(B, wakes_b));
    Self { lists, a, b }
  }

  /// Lists `entry` in `lane`, for `to`, and makes the wakes that it owes.
  fn push(&self, lane: usize, entry: u32, to: Option<Member>) -> Ticket {
    let mut wakes = Wakes::none();
    let ticket = self.lists.push(lane, &entry, to, &mut wakes);
    wake(wakes);
    ticket.expect("the lists are open, and the member has its seat")
  }

  /// `entry` asks for a member in `lane`, and the wakes that it owes are made.
  fn ask(&self, lane: usize, entry: u32) -> Option<Ticket> {
    let mut wakes = Wakes::none();
    let ticket = self.lists.ask(lane, &entry, &mut wakes);
    wake(wakes);
    ticket
  }

  /// One look of `me`'s, with the wakes that it owes made.
  fn look(&self, me: Member) -> Look<u32> {
    let looked = self.lists.look(me);
    wake(looked.wakes);
    looked.look
  }

  /// `me` looks, finds nothing, and waits.
  fn waits(&self, me: Member) {
    assert!(matches!(self.look(me), Look::Waiting));
  }

  /// How often A was woken, and B.
  fn wakes(&self) -> (usize, usize) {
    (self.a.wakes(), self.b.wakes())
  }

  /// The entry that `me` picks of its own streams.
  fn own(&self, me: Member) -> u32 {
    match self.look(me) {
      Look::Own(entry, _) => entry,
      Look::Unassigned(entry, _) => panic!("{entry} is no stream of its own"),
      Look::Prepare(entry, _) => panic!("{entry} asks for a member"),
      Look::Waiting | Look::Ended | Look::Closed => panic!("it finds nothing"),
    }
  }

  /// The entry that `me` picks of the streams that no member has.
  fn unassigned(&self, me: Member) -> u32 {
    match self.look(me) {
      Look::Unassigned(entry, _) => entry,
      Look::Own(entry, _) => panic!("{entry} is a stream of its own"),
      Look::Prepare(entry, _) => panic!("{entry} asks for a member"),
      Look::Waiting | Look::Ended | Look::Closed => panic!("it finds nothing"),
    }
  }
}

/// Makes `wakes`; none of them panics.
fn wake(wakes: Wakes) {
  let mut caught = Vec::new();
  wakes.wake(&mut caught);
  assert!(caught.is_empty());
}

#[test]
fn a_woken_member_that_takes_its_own_passes_its_wake_on() {
  let stand = Stand::<U1>::new(8, Array([false]));
  stand.waits(A);
  stand.waits(B);
  stand.push(0, 1, None);
  assert_eq!(stand.wakes(), (1, 0));
  // A has a stream of its own to take before the one that it was woken for: B is woken for that.
  stand.push(0, 2, Some(A));
  assert_eq!(stand.wakes(), (1, 1));
  assert_eq!(stand.own(A), 2);
  assert_eq!(stand.unassigned(B), 1);
}

#[test]
fn a_stream_that_asks_wakes_a_member_as_an_unassigned_one_does() {
  let stand = Stand::<U1>::new(9, Array([false]));
  stand.waits(A);
  stand.waits(B);
  assert!(stand.ask(0, 7).is_some());
  assert_eq!(stand.wakes(), (1, 0));
  stand.push(0, 8, None);
  assert_eq!(stand.wakes(), (1, 1));
  assert_eq!(stand.unassigned(A), 8);
  assert!(matches!(stand.look(B), Look::Prepare(7, _)));
}

#[test]
fn what_is_prepared_already_goes_first() {
  let stand = Stand::<U1>::new(9, Array([false]));
  assert!(stand.ask(0, 3).is_some());
  stand.push(0, 2, None);
  stand.push(0, 1, Some(A));
  assert_eq!(stand.own(A), 1);
  assert_eq!(stand.unassigned(A), 2);
  assert!(matches!(stand.look(A), Look::Prepare(3, _)));
}

#[test]
fn a_seat_keeps_what_it_was_asked_for() {
  let stand = Stand::<U1>::new(9, Array([false]));
  let ticket = stand.ask(0, 7).expect("the lists are open");
  assert!(matches!(stand.look(A), Look::Prepare(7, _)));
  let left = stand.lists.leave(A);
  wake(left.wakes);
  assert_eq!(left.holding, Some((7, ticket)));
}

#[test]
fn closed_lists_take_no_ask() {
  let stand = Stand::<U1>::new(9, Array([false]));
  assert!(stand.ask(0, 7).is_some());
  let (rows, woken) = stand.lists.close();
  wake(woken);
  assert_eq!(rows, [7]);
  assert!(stand.ask(0, 8).is_none());
}

#[test]
fn two_listings_wake_two_members() {
  let stand = Stand::<U1>::new(8, Array([false]));
  stand.waits(A);
  stand.waits(B);
  stand.push(0, 1, None);
  stand.push(0, 2, None);
  assert_eq!(stand.wakes(), (1, 1));
}

#[test]
fn a_place_woken_for_its_own_stream_stands_for_no_other() {
  let stand = Stand::<U1>::new(8, Array([false]));
  stand.waits(A);
  stand.waits(B);
  stand.push(0, 1, Some(A));
  assert_eq!(stand.wakes(), (1, 0));
  stand.push(0, 2, None);
  assert_eq!(stand.wakes(), (1, 1));
}

#[test]
fn a_look_that_finds_nothing_has_joined_the_line() {
  let stand = Stand::<U1>::new(8, Array([false]));
  stand.waits(A);
  stand.push(0, 1, None);
  assert_eq!(stand.wakes(), (1, 0));
}

#[test]
fn a_member_that_waits_is_woken_as_it_is_passed_over() {
  let stand = Stand::<U1>::new(8, Array([false]));
  stand.waits(A);
  stand.waits(B);
  wake(stand.lists.pass_over(A));
  assert_eq!(stand.wakes(), (1, 0));
  // It looks again, and waits behind B.
  stand.waits(A);
  stand.push(0, 1, None);
  assert_eq!(stand.wakes(), (1, 1));
}

#[test]
fn a_member_that_waits_is_woken_as_it_leaves() {
  let stand = Stand::<U1>::new(8, Array([false]));
  stand.waits(A);
  stand.waits(B);
  let left = stand.lists.leave(A);
  wake(left.wakes);
  assert_eq!(stand.wakes(), (1, 0));
  assert!(matches!(stand.look(A), Look::Closed));
  // B waited behind it, and is at the front now.
  stand.push(0, 1, None);
  assert_eq!(stand.wakes(), (1, 1));
}

#[test]
fn a_seat_that_stands_is_not_opened_over() {
  let stand = Stand::<U1>::new(8, Array([false]));
  stand.waits(B);
  let late = member(1, 1);
  // The rule is the caller's: a debug build says where it is broken, and no build loses the seat.
  let opened = catch_unwind(AssertUnwindSafe(|| {
    wake(stand.lists.open(late, Waker::noop().clone()));
  }));
  assert_eq!(opened.is_err(), cfg!(debug_assertions));
  assert!(matches!(stand.look(late), Look::Closed));
  stand.push(0, 2, None);
  assert_eq!(stand.wakes(), (0, 1));
  assert_eq!(stand.unassigned(B), 2);
}

#[test]
fn a_seat_keeps_what_it_holds_through_a_close() {
  for reclaimed in [true, false] {
    let stand = Stand::<U1>::new(8, Array([false]));
    let ticket = stand.push(0, 1, None);
    assert_eq!(stand.unassigned(A), 1);
    stand.push(0, 2, None);
    let (rows, wakes) = stand.lists.close();
    wake(wakes);
    assert_eq!(rows, [2]);
    if reclaimed {
      let left = stand.lists.leave(A);
      wake(left.wakes);
      assert_eq!(left.holding, Some((1, ticket)));
      assert!(left.rows.is_empty());
      assert!(stand.lists.empty().is_empty());
    } else {
      assert_eq!(stand.lists.empty(), [1]);
      assert!(matches!(stand.look(A), Look::Closed));
    }
  }
}

#[test]
fn a_generation_that_left_reaches_nothing_of_the_next_one() {
  let stand = Stand::<U1>::new(8, Array([false]));
  wake(stand.lists.leave(A).wakes);
  let next = member(0, 1);
  let (counter, waker) = Counter::waker();
  wake(stand.lists.open(next, waker));
  let ticket = stand.push(0, 1, Some(next));
  assert!(matches!(stand.look(A), Look::Closed));
  stand.lists.take_back(0, ticket, Some(A));
  let mut wakes = Wakes::none();
  assert!(stand.lists.push(0, &2, Some(A), &mut wakes).is_none());
  assert!(wakes.is_none());
  let left = stand.lists.leave(A);
  assert!(left.wakes.is_none() && left.holding.is_none() && left.rows.is_empty());
  // The next generation has its seat, and its stream; and then it waits, and is woken in its turn.
  assert_eq!(stand.own(next), 1);
  stand.waits(next);
  assert!(stand.lists.pass_over(A).is_none());
  stand.push(0, 3, None);
  assert_eq!(counter.wakes(), 1);
}

/// An entry whose drop reads whether the board's lock is held.
#[derive(Clone)]
struct Probe {
  lists: Weak<Lists<Probe, U1>>,
  /// How many drops found the lock held.
  held: Arc<AtomicUsize>,
}

impl Drop for Probe {
  fn drop(&mut self) {
    let held = self
      .lists
      .upgrade()
      .is_some_and(|lists| lists.board.try_lock().is_err());
    self.held.fetch_add(usize::from(held), Ordering::SeqCst);
  }
}

#[test]
fn no_door_drops_an_entry_under_the_lock() {
  let policy = TeamPolicy::new(TeamClock::monotonic(), |_| None, |_| None);
  let lists = Arc::new(Lists::<Probe, U1>::new(2, policy, Array([false])));
  let held = Arc::new(AtomicUsize::new(0));
  let push = |to| {
    let entry = Probe {
      lists: Arc::downgrade(&lists),
      held: Arc::clone(&held),
    };
    let mut wakes = Wakes::none();
    let ticket = lists.push(0, &entry, to, &mut wakes);
    wake(wakes);
    ticket.expect("the lists are open, and the member has its seat")
  };
  let look = |me| {
    let looked = lists.look(me);
    wake(looked.wakes);
    drop((looked.look, looked.let_go));
  };
  for me in [A, B] {
    wake(lists.open(me, Waker::noop().clone()));
  }
  for to in [Some(A), None] {
    let ticket = push(to);
    lists.take_back(0, ticket, to);
  }
  // A picks one entry, and then another: its second look lets the first go.
  push(None);
  push(None);
  look(A);
  look(A);
  // It leaves with what it picked last, and with a listing of its own.
  push(Some(A));
  let left = lists.leave(A);
  wake(left.wakes);
  drop((left.holding, left.rows));
  // The lists close over one that B picked, one of its own, and one that no member has.
  push(Some(B));
  look(B);
  push(Some(B));
  push(None);
  let (rows, wakes) = lists.close();
  wake(wakes);
  assert_eq!(rows.len(), 2);
  drop(rows);
  assert_eq!(lists.empty().len(), 1);
  // Every entry went, and none under the lock.
  assert_eq!(Arc::strong_count(&held), 1);
  assert_eq!(held.load(Ordering::SeqCst), 0);
}

#[test]
fn a_member_takes_a_more_urgent_unassigned_stream_before_its_own() {
  let stand = Stand::<U3>::new(8, Array([false; 3]));
  stand.push(1, 10, Some(A));
  stand.push(1, 11, None);
  stand.push(0, 12, None);
  assert_eq!(stand.unassigned(A), 12);
  // What is left of the unassigned is no more urgent than its own.
  assert_eq!(stand.own(A), 10);
  assert_eq!(stand.unassigned(A), 11);
}

#[test]
fn the_lanes_are_served_as_the_channel_serves_them() {
  let stand = Stand::<U3>::new(2, Array([true, false, false]));
  for entry in [10, 11, 12, 13] {
    stand.push(1, entry, None);
  }
  for entry in [20, 21] {
    stand.push(2, entry, None);
  }
  let mut served = vec![stand.unassigned(A)];
  // An express lane goes first, and passes no other over.
  stand.push(0, 1, None);
  served.extend((0..6).map(|_| stand.unassigned(A)));
  assert_eq!(served, [10, 1, 11, 20, 12, 13, 21]);
}

#[test]
fn a_closed_streams_listing_leaves_its_row() {
  let team = Team::new();
  let unassigned = team.reserve(1, false, None);
  wake(unassigned.committed());
  let own = team.reserve(2, false, Some(A));
  wake(own.committed());
  assert_eq!(team.lists.unassigned().len(), 1);
  assert_eq!(team.lists.rows_of(A).len(), 1);
  team.interrupt(&unassigned, None);
  assert!(team.lists.unassigned().is_empty());
  team.interrupt(&own, None);
  assert!(team.lists.rows_of(A).is_empty());
  team.finish();
}

#[test]
fn the_lists_do_not_end_before_a_closed_stream_is_swept() {
  let team = Team::new();
  let stream = team.reserve(1, false, None);
  let deferred = lock(&team.streams).interrupt(stream.id(), crate::Displacement::Withdrawn, None);
  wake(team.lists.closing());
  assert!(!team.lists.has_ended());
  team.run(deferred, None);
  assert!(team.lists.has_ended());
  team.finish();
}

/// What a member of the random law's is at.
enum Doing {
  /// It is about to look, or waits.
  Idle,
  /// It picked a stream; `own`: one of its own. An unassigned one is assigned to it first.
  Picked {
    stream: Stream<()>,
    ticket: Ticket,
    own: bool,
  },
  /// It works a stream's item, or found none to pop; or it drops a closed stream's state; or it
  /// finishes a stream, whose state goes before the check-in here.
  Holding {
    stream: Stream<()>,
    state: Option<Marble>,
    item: Option<Position>,
  },
}

/// One stream as the random law plays its queue and its marks.
struct Played {
  stream: Stream<()>,
  /// The items that were committed and not popped.
  queue: VecDeque<Position>,
  /// How many were committed.
  committed: u64,
  /// How many marks were told.
  told: u64,
  /// How many times its fate came.
  fates: usize,
  /// How many times its state came out for its `finish`.
  finished: usize,
}

/// The random law's team, and the parties that drive it: the producers, two members, each with its
/// generation, and the driver.
struct Play {
  team: Team<()>,
  streams: Vec<Played>,
  /// The reserves that are out: each one's stream, and whether its item ends it.
  reserves: Vec<(Stream<()>, bool)>,
  /// The asks that the lists hold: each one's stream, and its ticket.
  asks: Vec<(StreamId, Ticket)>,
  members: [(Member, Doing); 2],
  counters: Vec<Arc<Counter>>,
  stopping: bool,
  ended: bool,
}

impl Play {
  fn new() -> Self {
    Self {
      team: Team::new(),
      streams: Vec::new(),
      reserves: Vec::new(),
      asks: Vec::new(),
      members: [(A, Doing::Idle), (B, Doing::Idle)],
      counters: Vec::new(),
      stopping: false,
      ended: false,
    }
  }

  fn played(&mut self, stream: &Stream<()>) -> &mut Played {
    self
      .streams
      .iter_mut()
      .find(|played| played.stream.id() == stream.id())
      .expect("every stream of the law's is played")
  }

  /// Each fate that a run, or a mark, completed: once, and after every mark.
  fn hear(&mut self, stream: &Stream<()>, came: usize) {
    let played = self.played(stream);
    played.fates += came;
    assert!(played.fates <= 1, "a stream's fate comes once");
    if came > 0 {
      assert_eq!(
        played.told, played.committed,
        "a fate comes after every mark"
      );
    }
  }

  /// What a run completed: a run of this law's closes `stream` alone, where it closes one.
  fn ran(&mut self, stream: &Stream<()>, ran: &Ran) {
    self.hear(stream, ran.endings.len());
  }

  /// The mark of the item at `place` of `stream` is told.
  fn mark(&mut self, stream: &Stream<()>, place: Position, counts: bool) {
    let ending = tell(stream, place, counts);
    self.played(stream).told += 1;
    self.hear(stream, usize::from(ending.is_some()));
  }

  /// What a closed stream's queue still holds is drained, settled and told.
  fn drain(&mut self) {
    for played in &mut self.streams {
      if !played.stream.is_closed() {
        continue;
      }
      while let Some(place) = played.queue.pop_front() {
        let ending = settle_and_tell(&played.stream, place, OutcomeKind::Displaced, false);
        played.told += 1;
        if ending.is_some() {
          played.fates += 1;
          assert_eq!(played.told, played.committed);
        }
      }
    }
  }

  fn reserve(&mut self, key: u8, ends: bool, placed: Option<Member>) {
    if self.stopping {
      return;
    }
    let (stream, deferred) = self.team.try_reserve(key, ends, placed, || ());
    self.team.run(deferred, None);
    let Some(stream) = stream else { return };
    if self
      .streams
      .iter()
      .all(|played| played.stream.id() != stream.id())
    {
      self.streams.push(Played {
        stream: Arc::clone(&stream),
        queue: VecDeque::new(),
        committed: 0,
        told: 0,
        fates: 0,
        finished: 0,
      });
    }
    self.reserves.push((stream, ends));
  }

  /// A reserve sends its item, where `sends`, and its stream's queue still takes one; else it goes
  /// unsent.
  fn send(&mut self, at_reserve: usize, sends: bool) {
    if self.reserves.is_empty() {
      return;
    }
    let (stream, ends) = self.reserves.swap_remove(at_reserve % self.reserves.len());
    if sends && !self.stopping && !stream.is_closed() {
      let played = self.played(&stream);
      played.queue.push_back(at(played.committed, ends));
      played.committed += 1;
      wake(stream.committed());
    } else if stream.unsent(ends) {
      let ran = self.team.dropped(&stream, ends);
      self.ran(&stream, &ran);
    }
  }

  /// One step of the member at `place`; `gives_up`: a turn that ends here gives its stream up.
  fn step(&mut self, place: usize, gives_up: bool) {
    let me = self.members[place].0;
    let doing = mem::replace(&mut self.members[place].1, Doing::Idle);
    self.members[place].1 = match doing {
      Doing::Idle => match self.team.picks(me) {
        Look::Own(stream, ticket) => Doing::Picked {
          stream,
          ticket,
          own: true,
        },
        Look::Unassigned(stream, ticket) => Doing::Picked {
          stream,
          ticket,
          own: false,
        },
        Look::Prepare(stream, ticket) => {
          let asked = self.asks.len();
          self.asks.retain(|ask| *ask != (stream.id(), ticket));
          assert_eq!(self.asks.len() + 1, asked, "an ask is picked once");
          Doing::Idle
        }
        Look::Waiting | Look::Ended | Look::Closed => Doing::Idle,
      },
      Doing::Picked {
        stream,
        ticket,
        own: false,
      } => {
        self.team.assign(&stream, me);
        Doing::Picked {
          stream,
          ticket,
          own: true,
        }
      }
      Doing::Picked {
        stream,
        ticket,
        own: true,
      } => {
        let (checked, _, wakes) = stream.check_out(me, ticket);
        wake(wakes);
        match checked {
          Checked::Stale | Checked::Skip => Doing::Idle,
          Checked::Drop(state) => Doing::Holding {
            stream,
            state,
            item: None,
          },
          Checked::Work(state) => {
            let item = self.played(&stream).queue.pop_front();
            Doing::Holding {
              stream,
              state: state.or_else(|| Some(Marble::new().0)),
              item,
            }
          }
          Checked::Finish(state) => {
            assert!(
              self.stopping,
              "a stream is finished at a graceful stop alone"
            );
            let played = self.played(&stream);
            assert!(played.queue.is_empty(), "each of its items was worked");
            played.finished += 1;
            drop(state);
            Doing::Holding {
              stream,
              state: None,
              item: None,
            }
          }
        }
      }
      Doing::Holding {
        stream,
        state,
        item: Some(item),
      } => {
        if let Some((last, by)) = stream.settles(item, OutcomeKind::Answered, true) {
          let ran = self.team.settled(&stream, last, by);
          self.ran(&stream, &ran);
        }
        self.mark(&stream, item, true);
        Doing::Holding {
          stream,
          state,
          item: None,
        }
      }
      Doing::Holding {
        stream,
        state,
        item: None,
      } => {
        if gives_up {
          let ran = self.team.interrupt(&stream, Some(me));
          self.ran(&stream, &ran);
        }
        let (closed, state, ending) = checked_in(stream.check_in(me, state, gives_up));
        self.hear(&stream, usize::from(ending.is_some()));
        if closed {
          drop(state);
          self.team.ended(&stream, me);
        }
        Doing::Idle
      }
    };
  }

  /// The member at `place` is passed over: it is not run.
  fn pass(&mut self, place: usize) {
    let (me, doing) = &self.members[place];
    let hold = match doing {
      Doing::Holding { stream, .. } => Some(Hold::State(stream.id())),
      Doing::Idle | Doing::Picked { .. } => None,
    };
    wake(self.team.lists.pass_over(*me));
    let (_, deferred) = lock(&self.team.streams).passed_over(*me, hold);
    self.team.run(deferred, None);
  }

  /// The member at `place` is reclaimed, and its place's next generation is enlisted.
  fn reclaim(&mut self, place: usize) {
    let me = self.members[place].0;
    let doing = mem::replace(&mut self.members[place].1, Doing::Idle);
    let ran = self.team.reclaim(me);
    match doing {
      Doing::Holding { stream, item, .. } => {
        self.ran(&stream, &ran);
        if let Some(item) = item {
          assert!(stream.settles(item, OutcomeKind::Blamed, true).is_none());
          self.mark(&stream, item, true);
        }
      }
      Doing::Idle | Doing::Picked { .. } => assert!(ran.endings.is_empty()),
    }
    let index = me.index().get();
    let next = member(index, me.generation().get() + 1);
    let (counter, waker) = Counter::waker();
    self.counters.push(counter);
    self.team.enlist(next, waker);
    self.members[place].0 = next;
  }

  /// One of the streams asks for a member. No window stands behind it: the lists are asked alone.
  fn ask(&mut self, at_stream: usize) {
    let Some(played) = self.streams.get(at_stream % self.streams.len().max(1)) else {
      return;
    };
    let mut wakes = Wakes::none();
    let ticket = self.team.lists.ask(0, &played.stream, &mut wakes);
    wake(wakes);
    let ticket = ticket.expect("the lists are open until the end");
    self.asks.push((played.stream.id(), ticket));
  }

  /// One of the asks is taken back.
  fn take_back_ask(&mut self, at_ask: usize) {
    if !self.asks.is_empty() {
      let (_, ticket) = self.asks.swap_remove(at_ask % self.asks.len());
      self.team.lists.take_back_ask(0, ticket);
    }
  }

  /// A graceful stop: every open stream's queue closes, and is counted in; and then the lists.
  fn stop(&mut self) {
    if mem::replace(&mut self.stopping, true) {
      return;
    }
    for played in &self.streams {
      if !played.stream.is_closed() {
        let (ending, wakes) = counted_in(&played.stream, played.committed);
        assert!(ending.is_none(), "an open stream has no fate");
        wake(wakes);
      }
    }
    wake(self.team.lists.closing());
  }

  /// The draws are out, and the team stops gracefully: every reserve that is out goes unsent, and
  /// both members step until neither finds anything. By then the lists have ended; and each open
  /// stream that an item was worked of was finished once, and no other was.
  fn wind_down(&mut self) {
    while !self.reserves.is_empty() {
      self.send(0, false);
    }
    let idle = |play: &Self| {
      let mut members = play.members.iter();
      members.all(|(_, doing)| matches!(doing, Doing::Idle))
    };
    loop {
      let before = idle(self);
      for place in 0..self.members.len() {
        self.step(place, false);
        self.drain();
        self.audit();
      }
      if before && idle(self) {
        break;
      }
    }
    assert!(self.team.lists.has_ended(), "nobody finds anything more");
    for played in &self.streams {
      if !played.stream.is_closed() {
        assert_eq!(played.finished, usize::from(played.committed > 0));
      }
    }
  }

  /// Asserts what holds between two doors.
  fn audit(&mut self) {
    let mut listed = Vec::new();
    let has_ended = self.ended;
    {
      let board = lock(&self.team.lists.board);
      let seats = || board.seats.iter().flatten();
      let free = seats().filter(|seat| seat.is_free()).count();
      assert_eq!(board.free, free, "the count of the free places");
      assert!(
        board.free >= board.unassigned.len + board.to_prepare.len || board.line.is_empty(),
        "a place waits beside a listing that no place was woken for"
      );
      let queued = seats().filter(|seat| matches!(seat.place, Place::Queued(_)));
      assert_eq!(
        board.line.len(),
        queued.count(),
        "the line is the places that wait"
      );
      let rows = seats()
        .map(|seat| (Some(seat.member), &seat.own))
        .chain([(None, &board.unassigned)]);
      for (whose, rows) in rows {
        let entries = rows.rows.iter().flatten();
        let before = listed.len();
        listed.extend(entries.map(|(&ticket, (stream, _))| (stream.id(), ticket, whose)));
        assert_eq!(rows.len, listed.len() - before, "the count of the listings");
      }
      let asks = board.to_prepare.rows.iter().flatten();
      let asks: Vec<_> = asks
        .map(|(&ticket, (stream, _))| (stream.id(), ticket))
        .collect();
      assert_eq!(asks.len(), board.to_prepare.len, "the count of the asks");
      assert_eq!(asks.len(), self.asks.len());
      assert!(
        self.asks.iter().all(|ask| asks.contains(ask)),
        "an ask rests until it is picked, or taken back"
      );
      // Busy at the instant that they ended; an idle stream may be closed later.
      if board.ended {
        assert!(board.line.is_empty(), "a place waits past the end");
        assert!(self.ended || board.busy == 0, "the lists ended too soon");
        self.ended = true;
      } else {
        assert!(
          !board.closing || board.busy > 0,
          "nothing keeps the lists from their end"
        );
      }
    }
    assert!(
      has_ended
        || !self.ended
        || !self
          .streams
          .iter()
          .any(|played| played.stream.wants_a_member()),
      "the lists ended over a stream that wants a member"
    );
    let picked: Vec<_> = self
      .members
      .iter()
      .filter_map(|(_, doing)| match doing {
        Doing::Picked { stream, ticket, .. } => Some((stream.id(), *ticket)),
        Doing::Idle | Doing::Holding { .. } => None,
      })
      .collect();
    for played in &self.streams {
      let id = played.stream.id();
      let rows: Vec<_> = listed.iter().filter(|listed| listed.0 == id).collect();
      match played.stream.listing() {
        Some((ticket, to)) => assert!(
          rows == [&(id, ticket, to)] || (rows.is_empty() && picked.contains(&(id, ticket))),
          "a listing is in one row, or was picked: {rows:?}"
        ),
        None => {
          assert!(rows.is_empty(), "a row holds a stale listing: {rows:?}");
          assert!(
            !played.stream.wants_a_member(),
            "{id:?} has work, or a state to finish or to drop, and is listed nowhere"
          );
        }
      }
    }
    let busy = self.streams.iter().filter(|played| played.stream.is_busy());
    assert_eq!(lock(&self.team.lists.board).busy, busy.count());
  }

  /// The end of the team: every handle but the law's own goes.
  fn finish(self) {
    let Self {
      team,
      streams,
      reserves,
      members,
      ..
    } = self;
    team.finish();
    drop((team, reserves, members));
    for played in streams {
      assert_eq!(Arc::strong_count(&played.stream), 1);
    }
  }
}

/// Plays one step for each of `draws`, with the audit after each.
fn play(draws: &[(u8, u8)]) {
  let mut play = Play::new();
  for &(door, draw) in draws {
    let place = usize::from(draw % 2);
    match door {
      0..=4 => {
        let placed = match draw / 16 % 4 {
          0 => Some(play.members[0].0),
          1 => Some(play.members[1].0),
          _ => None,
        };
        play.reserve(draw % 4, draw & 8 != 0, placed);
      }
      5..=9 => play.send(usize::from(draw), true),
      10 => play.send(usize::from(draw), false),
      11..=22 => play.step(place, draw & 14 == 0),
      23 => play.pass(place),
      24 => play.reclaim(place),
      25 => {
        if let Some(played) = play
          .streams
          .get(usize::from(draw) % play.streams.len().max(1))
        {
          let stream = Arc::clone(&played.stream);
          let ran = play.team.interrupt(&stream, None);
          play.ran(&stream, &ran);
        }
      }
      26 => play.ask(usize::from(draw)),
      27 => play.take_back_ask(usize::from(draw)),
      _ => {
        if draw < 64 {
          play.stop();
        }
      }
    }
    play.drain();
    play.audit();
  }
  if play.stopping {
    play.wind_down();
  }
  play.finish();
}

proptest! {
  /// Whatever the producers, two members and the driver do, in whatever order: a woken place stands
  /// for each listing that anyone may take, a stream is listed once, the lists count what keeps the
  /// team, and they do not end while a stream does. And a graceful stop hands each open stream that
  /// worked an item out once more, for its `finish`.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn the_lists_hold_over_random_doors(
    draws in proptest::collection::vec((0_u8..29, any::<u8>()), 160),
  ) {
    play(&draws);
  }
}

#[test]
fn unassigned_urgent_work_respects_owned_lane_pass_limit() {
  let stand = Stand::<typenum::U2>::new(1, Array([false, false]));
  // Member A owns a ready lane-1 (Batch) stream; pass_limit is 1 and neither lane is express.
  stand.push(1, 100, Some(A));

  // First fresh unassigned lane-0 (Interactive) stream may pass lane 1 once.
  stand.push(0, 1, None);
  assert_eq!(stand.unassigned(A), 1);

  // Second fresh unassigned lane-0 stream arrives: lane 1 has already been passed over once
  // (pass_limit = 1), so lane 1 is now owed service.
  stand.push(0, 2, None);
  let second = stand.look(A);
  assert!(
    matches!(second, Look::Own(100, _)),
    "owned lane-1 stream must be served once passed over pass_limit times"
  );
}

#[cfg(feature = "test-util")]
#[test]
fn unassigned_urgent_work_respects_owned_lane_max_wait() {
  use core::time::Duration;

  let clock = fairlane::ManualClock::new();
  let policy = TeamPolicy::new(
    TeamClock::manual(clock.clone()),
    |_| None,
    |row: Row<typenum::U2>| (row.index() == 1).then_some(Duration::from_millis(10)),
  );
  let lists = Lists::<u32, typenum::U2>::new(1, policy, Array([false, false]));
  let (_a, waker_a) = Counter::waker();
  wake(lists.open(A, waker_a));

  let mut wakes = Wakes::none();
  assert!(lists.push(1, &100, Some(A), &mut wakes).is_some());
  wake(wakes);

  // Advance well past lane 1's 10ms max_wait, then enqueue an unassigned lane-0 stream.
  clock.advance(Duration::from_secs(1));
  let mut wakes = Wakes::none();
  assert!(lists.push(0, &1, None, &mut wakes).is_some());
  wake(wakes);

  let looked = lists.look(A);
  wake(looked.wakes);
  assert!(
    matches!(looked.look, Look::Own(100, _)),
    "owned lane-1 stream waiting past max_wait must be served ahead of non-express unassigned lane 0"
  );
}
