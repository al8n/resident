//! A keyed team's lists: which streams are ready, for whom, and which member is woken for them.
//!
//! One lock, the board's, holds everything: the rows of the streams that no member has; the rows of
//! the streams that ask for a member to prepare an item; for each member that stands its seat, with
//! the rows of its own streams, and what it picked last; the line of the places that wait; and how
//! many streams keep the team from its end.
//!
//! - **A listing is one ticket,** and rests in one row until a look picks it, or its stream takes it
//!   back. A stream's own words say which ticket is its listing now, so a ticket that was taken back
//!   after it was picked is worth nothing to whoever holds it.
//! - **A free place stands for one listing that anyone may take:** of a stream that no member has,
//!   or of one that asks for an item to be prepared. A place is free where it was woken, has not
//!   looked since, and has no stream of its own to take first. Every door but
//!   [`take_back`](Lists::take_back) and [`take_back_ask`](Lists::take_back_ask), which only take
//!   away, ends by waking places from the front of the line until the free ones are as many as those
//!   listings of both kinds together, or until none waits. One count serves both: a place that was
//!   woken takes whichever it finds.
//! - **A look makes one choice of a lane,** over the lanes of the member's own streams and the more
//!   urgent ones of those that no member has: so the numbers of the team's policy hold between the
//!   two as well. How often a lane was passed over is counted with the rows it is served from: a
//!   member counts its own lanes, and the team those of the streams that no member has.
//! - **The end is one word,** set where the streams that keep the team busy fall to none while it is
//!   closing. It wakes every place that waits.
//! - **No code of a caller's runs under the lock.** A lane is read by its index, through the crate's
//!   own [`Row`]; an entry is a handle whose clone is a count; and what a door lets go of is
//!   answered, for its caller to drop once the lock is let go. So is every wake.

use core::{fmt, marker::PhantomData, mem, ops::Range, task::Waker};
use std::collections::BTreeMap;

use fairlane::{Lane, LaneView, PerLane, Policy, choice};
use hybrid_array::{Array, ArraySize};

use crate::{
  Member, MemberIndex,
  entry::Wakes,
  policy::TeamPolicy,
  sync::{Mutex, lock},
};

/// One listing's name: a count, never used again in the team's life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Ticket(u64);

/// A lane of the team's vocabulary, by its index alone: no lane method of a caller's runs under the
/// board's lock.
pub(crate) struct Row<N>(usize, PhantomData<fn() -> N>);

impl<N> Row<N> {
  /// The row at `index`.
  pub(crate) const fn at(index: usize) -> Self {
    Self(index, PhantomData)
  }
}

// By hand, with no bound on `N`: a row is its index.
impl<N> Clone for Row<N> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<N> Copy for Row<N> {}

impl<N> PartialEq for Row<N> {
  fn eq(&self, other: &Self) -> bool {
    self.0 == other.0
  }
}

impl<N> Eq for Row<N> {}

impl<N> fmt::Debug for Row<N> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("Row").field(&self.0).finish()
  }
}

impl<N: ArraySize> Lane for Row<N> {
  type N = N;

  fn index(self) -> usize {
    self.0
  }

  fn from_index(index: usize) -> Option<Self> {
    (index < N::USIZE).then(|| Self::at(index))
  }

  fn as_str(self) -> &'static str {
    "lane"
  }
}

/// When a listing was made, as the team's policy reads it.
type Stamp<N> = <TeamPolicy<Row<N>> as Policy<Row<N>>>::Stamp;

/// A keyed team's lists. `E` is a stream's handle: its clone is a count.
pub(crate) struct Lists<E, N: ArraySize> {
  board: Mutex<Board<E, N>>,
  /// Which lane is owed service, as a pooled team's channel reads it: its numbers are live.
  policy: TeamPolicy<Row<N>>,
  /// Which lanes are served before the policy is asked.
  express: Array<bool, N>,
}

/// What the lists' one lock holds.
struct Board<E, N: ArraySize> {
  /// The listings that no member has.
  unassigned: Rows<E, N>,
  /// The listings of the streams that ask for a member to prepare an item, whoever's they are.
  to_prepare: Rows<E, N>,
  /// Each member's seat, by its index: none where nobody stands.
  seats: Vec<Option<Seat<E, N>>>,
  /// The places that are `Queued`, by their join, which rises: the front has waited longest.
  line: BTreeMap<u64, usize>,
  /// How many places are free.
  free: usize,
  /// How many streams keep the team from its end.
  busy: usize,
  /// The team is stopping gracefully: once `busy` is none, it has ended.
  closing: bool,
  /// No listing is to come.
  ended: bool,
  /// The rows were emptied for good.
  closed: bool,
  /// The next ticket, and the next join.
  next: u64,
}

/// One member's seat.
struct Seat<E, N: ArraySize> {
  member: Member,
  /// The crate's own waker of its generation: its clone is a count.
  waker: Waker,
  /// The listings of the member's own streams.
  own: Rows<E, N>,
  place: Place,
  /// What the member picked at its last look, with its ticket.
  holding: Option<(E, Ticket)>,
}

/// Where a member stands to the line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
  /// It waits for nothing: it is at work, or is about to look.
  Away,
  /// It looked, found nothing, and waits under this join.
  Queued(u64),
  /// It was taken from the line and woken, and has not looked since.
  Woken,
}

impl<E, N: ArraySize> Seat<E, N> {
  /// Whether the place is free: woken, with no stream of its own to take first.
  const fn is_free(&self) -> bool {
    matches!(self.place, Place::Woken) && self.own.is_empty()
  }
}

/// Listings by their lane, each row in the order of its tickets.
struct Rows<E, N: ArraySize> {
  rows: Array<BTreeMap<Ticket, (E, Stamp<N>)>, N>,
  /// How many picks went to another lane while a lane's row held a listing, since its last one.
  passed_over: PerLane<u64, Row<N>>,
  /// How many listings the rows hold.
  len: usize,
}

impl<E, N: ArraySize> Rows<E, N> {
  fn new() -> Self {
    Self {
      rows: Array::from_fn(|_| BTreeMap::new()),
      passed_over: PerLane::default(),
      len: 0,
    }
  }

  const fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Lists `entry` in `lane`, under `ticket`, which is later than every ticket here.
  fn add(&mut self, lane: usize, ticket: Ticket, entry: E, stamp: Stamp<N>) {
    self.rows[lane].insert(ticket, (entry, stamp));
    self.len += 1;
  }

  /// Takes the listing `ticket` out of `lane`'s row, where it is still there.
  fn take(&mut self, lane: usize, ticket: Ticket) -> Option<E> {
    let (entry, _) = self.rows[lane].remove(&ticket)?;
    self.len -= 1;
    Some(entry)
  }

  /// The index of the most urgent row that is not empty.
  fn first(&self) -> Option<usize> {
    self.rows.iter().position(|row| !row.is_empty())
  }

  /// Takes the oldest listing of `lane`'s row, where a choice of `lanes` served it; and keeps how
  /// often each of those was passed over by then.
  fn serve(&mut self, lanes: Range<usize>, choice: &Choice<N>) -> Option<(E, Ticket)> {
    if let Some(passed_over) = &choice.passed_over {
      for row in lanes.clone().map(Row::at) {
        *self.passed_over.get_mut(row) = *passed_over.get(row);
      }
    }
    if !lanes.contains(&choice.lane) {
      return None;
    }
    let (ticket, (entry, _)) = self.rows[choice.lane].pop_first()?;
    self.len -= 1;
    Some((entry, ticket))
  }

  /// Moves every listing's entry into `into`: by the lanes, and in the order of the tickets.
  fn empty_into(&mut self, into: &mut Vec<E>) {
    for row in self.rows.iter_mut() {
      into.extend(mem::take(row).into_values().map(|(entry, _)| entry));
    }
    self.len = 0;
  }
}

/// Which lane is served next.
struct Choice<N: ArraySize> {
  lane: usize,
  /// How often each lane has been passed over once this choice is made. None: the lane is express,
  /// and is served before the others are asked.
  passed_over: Option<PerLane<u64, Row<N>>>,
}

impl<N: ArraySize> Choice<N> {
  /// The choice over the lanes, where `rows` says which rows a lane is served from, as the channel
  /// chooses an item's lane: the first express lane that waits; else the lane that `policy` owes
  /// service, or the most urgent one, and it is counted. None where every row is empty.
  fn of<'a, E: 'a>(
    rows: impl Fn(usize) -> &'a Rows<E, N>,
    policy: &TeamPolicy<Row<N>>,
    express: &Array<bool, N>,
  ) -> Option<Self> {
    let waits = |&lane: &usize| !rows(lane).rows[lane].is_empty();
    let ahead = (0..N::USIZE).filter(|&lane| express[lane]).find(waits);
    if let Some(lane) = ahead {
      return Some(Self {
        lane,
        passed_over: None,
      });
    }
    let mut passed_over = PerLane::default();
    let mut view = LaneView::new(policy.stamp());
    for lane in 0..N::USIZE {
      let (rows, row) = (rows(lane), Row::at(lane));
      let count = *rows.passed_over.get(row);
      *passed_over.get_mut(row) = count;
      if let Some((_, (_, oldest))) = rows.rows[lane].first_key_value() {
        view = view.with_lane(row, rows.rows[lane].len(), Some(*oldest), count);
      }
    }
    let served = choice::choose(&view, policy)?;
    choice::count(&mut passed_over, served, &view);
    Some(Self {
      lane: served.index(),
      passed_over: Some(passed_over),
    })
  }
}

/// What a look found.
pub(crate) enum Look<E> {
  /// A stream of the member's own, with its ticket.
  Own(E, Ticket),
  /// A stream that no member has, with its ticket.
  Unassigned(E, Ticket),
  /// A stream that asks for an item to be prepared, with its ticket.
  Prepare(E, Ticket),
  /// Nothing: the member's place has joined the line, and is woken once there is something.
  Waiting,
  /// Nothing, and nothing is to come.
  Ended,
  /// The member has no seat.
  Closed,
}

/// What a look answers.
#[must_use = "its wakes are owed, and what it lets go is dropped after them"]
pub(crate) struct Looked<E> {
  pub(crate) look: Look<E>,
  /// What the member had picked before. Its drop may be the last of a stream's: it is dropped with
  /// no lock held, after the wakes.
  pub(crate) let_go: Option<(E, Ticket)>,
  pub(crate) wakes: Wakes,
}

/// What a member's seat held as it left. An entry's drop may be the last of a stream's: each is
/// dropped with no lock held, after the wakes.
#[must_use = "its wakes are owed, and what it lets go is dropped after them"]
pub(crate) struct Left<E> {
  /// What the member picked at its last look, with its ticket.
  pub(crate) holding: Option<(E, Ticket)>,
  /// The entry of each listing of its rows.
  pub(crate) rows: Vec<E>,
  pub(crate) wakes: Wakes,
}

impl<E, N: ArraySize> Board<E, N> {
  /// The next ticket's number, or the next join's.
  const fn count(&mut self) -> u64 {
    let next = self.next;
    self.next += 1;
    next
  }

  /// The place of `member`'s own seat, where that very generation has one.
  fn place_of(&self, member: Member) -> Option<usize> {
    let at = place(member.index())?;
    let seat = self.seats.get(at)?.as_ref()?;
    (seat.member == member).then_some(at)
  }

  /// The one way to change a seat: the count of the free places follows it. None where nobody has
  /// the seat at `at`.
  fn change<R>(&mut self, at: usize, step: impl FnOnce(&mut Seat<E, N>) -> R) -> Option<R> {
    let seat = self.seats.get_mut(at)?.as_mut()?;
    self.free -= usize::from(seat.is_free());
    let answer = step(seat);
    self.free += usize::from(seat.is_free());
    Some(answer)
  }

  /// The place at `at` leaves the line, and is `Away`.
  fn step_out(&mut self, at: usize) {
    let left = self.change(at, |seat| mem::replace(&mut seat.place, Place::Away));
    if let Some(Place::Queued(join)) = left {
      self.line.remove(&join);
    }
  }

  /// The place at `at` leaves the line by another party's act, a pass or a reclaim, and is `Away`.
  /// Answers its member's waker where it was in the line: the member may have joined it after the
  /// reading that called for the act, and out of the line nothing else would wake it.
  #[must_use = "the member is owed this wake"]
  fn turn_out(&mut self, at: usize) -> Option<Waker> {
    let waited = self.change(at, |seat| {
      matches!(seat.place, Place::Queued(_)).then(|| seat.waker.clone())
    });
    self.step_out(at);
    waited.flatten()
  }

  /// Takes what the member at `at` is to work next: a stream of its own, or one that no member has
  /// in a lane more urgent than every lane in which one of its own is listed. One choice serves
  /// both, so a lane of its own that is owed service goes before the more urgent ones.
  fn pick(
    &mut self,
    at: usize,
    policy: &TeamPolicy<Row<N>>,
    express: &Array<bool, N>,
  ) -> Option<Look<E>> {
    let own = &self.seats.get(at)?.as_ref()?.own;
    let below = own.first().unwrap_or(N::USIZE);
    let unassigned = &self.unassigned;
    let rows = |lane| if lane < below { unassigned } else { own };
    let choice = Choice::of(rows, policy, express)?;
    let urgent = self.unassigned.serve(0..below, &choice);
    let own = self.change(at, |seat| seat.own.serve(below..N::USIZE, &choice));
    match (urgent, own.flatten()) {
      (Some((entry, ticket)), _) => Some(Look::Unassigned(entry, ticket)),
      (None, Some((entry, ticket))) => Some(Look::Own(entry, ticket)),
      (None, None) => None,
    }
  }

  /// The last line of every door but the two that take back: wakes places from the front of the
  /// line until the free ones are as many as the listings that anyone may take; and every place once
  /// the lists have ended.
  fn wake_free(&mut self, wakes: &mut Wakes) {
    while (self.ended || self.free < self.unassigned.len + self.to_prepare.len)
      && let Some((_, at)) = self.line.pop_first()
    {
      self.change(at, |seat| {
        seat.place = Place::Woken;
        wakes.push(seat.waker.clone());
      });
    }
  }

  /// The lists have ended, where the team is closing and no stream keeps it.
  const fn settle_end(&mut self) {
    if self.closing && self.busy == 0 {
      self.ended = true;
    }
  }
}

impl<E, N: ArraySize> Lists<E, N> {
  /// The lists of a team of `width` places: no seat, no listing, and nothing counted. `policy`
  /// says which lane is owed service, and `express` which lanes are served before it is asked.
  pub(crate) fn new(width: usize, policy: TeamPolicy<Row<N>>, express: Array<bool, N>) -> Self {
    Self {
      board: Mutex::new(Board {
        unassigned: Rows::new(),
        to_prepare: Rows::new(),
        seats: core::iter::repeat_with(|| None).take(width).collect(),
        line: BTreeMap::new(),
        free: 0,
        busy: 0,
        closing: false,
        ended: false,
        closed: false,
        next: 0,
      }),
      policy,
      express,
    }
  }

  /// `me` has a seat from now on, with no listing, and is `Away`; `waker` is its generation's own.
  /// The generation before it at its place has left its seat by then. Where a seat still stands
  /// there, it stays, and nothing changes: `me` has none.
  #[must_use = "its wakes are owed"]
  pub(crate) fn open(&self, me: Member, waker: Waker) -> Wakes {
    let mut wakes = Wakes::none();
    let mut board = lock(&self.board);
    if let Some(at) = place(me.index())
      && let Some(slot) = board.seats.get_mut(at)
    {
      debug_assert!(slot.is_none(), "a place's last generation left its seat");
      if slot.is_none() {
        *slot = Some(Seat {
          member: me,
          waker,
          own: Rows::new(),
          place: Place::Away,
          holding: None,
        });
      }
    }
    board.wake_free(&mut wakes);
    wakes
  }

  /// A stream's listing `ticket` in `lane` is taken back: it leaves its row, among `to`'s own or
  /// the unassigned, where it is still there. It wakes nobody, since it only takes away.
  ///
  /// The entry that leaves is never the last of its stream's: whoever calls holds another.
  pub(crate) fn take_back(&self, lane: usize, ticket: Ticket, to: Option<Member>) {
    let taken = {
      let mut board = lock(&self.board);
      match to {
        None => board.unassigned.take(lane, ticket),
        Some(member) => board.place_of(member).and_then(|at| {
          board
            .change(at, |seat| seat.own.take(lane, ticket))
            .flatten()
        }),
      }
    };
    drop(taken);
  }

  /// A stream's ask `ticket` in `lane` is taken back, where it is still listed. It wakes nobody,
  /// since it only takes away.
  ///
  /// The entry that leaves is never the last of its stream's: whoever calls holds another.
  pub(crate) fn take_back_ask(&self, lane: usize, ticket: Ticket) {
    let taken = lock(&self.board).to_prepare.take(lane, ticket);
    drop(taken);
  }

  /// How many streams ask for a member to prepare an item.
  pub(crate) fn preparable(&self) -> usize {
    lock(&self.board).to_prepare.len
  }

  /// `me` was passed over: its place leaves the line, and its rows and what it picked stay. It is
  /// at the back once it looks again.
  ///
  /// Where its place was in the line it is woken too, after the others.
  #[must_use = "its wakes are owed"]
  pub(crate) fn pass_over(&self, me: Member) -> Wakes {
    let mut wakes = Wakes::none();
    let mut board = lock(&self.board);
    let passed = board.place_of(me).and_then(|at| board.turn_out(at));
    board.wake_free(&mut wakes);
    if let Some(waker) = passed {
      wakes.push(waker);
    }
    wakes
  }

  /// `me` leaves: its seat goes, and is answered. Where its place was in the line it is woken too,
  /// after the others: it reads its fence, or finds no seat.
  pub(crate) fn leave(&self, me: Member) -> Left<E> {
    let mut wakes = Wakes::none();
    let mut rows = Vec::new();
    let mut board = lock(&self.board);
    let (seat, waited) = match board.place_of(me) {
      Some(at) => {
        // `Away` first: a place that is not in the line, and not free, is no part of any count.
        let waited = board.turn_out(at);
        (board.seats[at].take(), waited)
      }
      None => (None, None),
    };
    board.wake_free(&mut wakes);
    drop(board);
    if let Some(waker) = waited {
      wakes.push(waker);
    }
    let holding = seat.and_then(|mut seat| {
      seat.own.empty_into(&mut rows);
      seat.holding
    });
    Left {
      holding,
      rows,
      wakes,
    }
  }

  /// One stream more keeps the team from its end, where `up`; else one less. Where none is left
  /// while the team is closing, the lists have ended.
  pub(crate) fn count(&self, up: bool, wakes: &mut Wakes) {
    let mut board = lock(&self.board);
    if up {
      board.busy += 1;
    } else {
      board.busy -= 1;
    }
    board.settle_end();
    board.wake_free(wakes);
  }

  /// The team is stopping gracefully: the lists end as soon as no stream keeps them.
  #[must_use = "its wakes are owed"]
  pub(crate) fn closing(&self) -> Wakes {
    let mut wakes = Wakes::none();
    let mut board = lock(&self.board);
    board.closing = true;
    board.settle_end();
    board.wake_free(&mut wakes);
    wakes
  }

  /// The lists end, and take no listing from now on. It answers the entry of every listing, to be
  /// dropped with no lock held, after the wakes.
  ///
  /// The seats stay, each with what its member picked: a reclaim that follows still reads it.
  pub(crate) fn close(&self) -> (Vec<E>, Wakes) {
    let mut wakes = Wakes::none();
    let mut rows = Vec::new();
    let mut board = lock(&self.board);
    board.ended = true;
    board.closed = true;
    board.unassigned.empty_into(&mut rows);
    board.to_prepare.empty_into(&mut rows);
    for at in 0..board.seats.len() {
      board.change(at, |seat| seat.own.empty_into(&mut rows));
    }
    board.wake_free(&mut wakes);
    drop(board);
    (rows, wakes)
  }

  /// Every seat goes, once the lists are closed, and where no member's reclaim is to come: it
  /// answers what each member had picked, to be dropped with no lock held. A later look finds no
  /// seat.
  pub(crate) fn empty(&self) -> Vec<E> {
    let seats: Vec<Seat<E, N>> = {
      let mut board = lock(&self.board);
      debug_assert!(board.closed, "the seats go once the lists are closed");
      board.line.clear();
      board.free = 0;
      board.seats.iter_mut().filter_map(Option::take).collect()
    };
    seats
      .into_iter()
      .filter_map(|seat| seat.holding.map(|(entry, _)| entry))
      .collect()
  }
}

impl<E: Clone, N: ArraySize> Lists<E, N> {
  /// Lists `entry` in `lane`: among `to`'s own streams, or, where it names nobody, the unassigned.
  /// Its ticket; or none, and nothing is listed, where the lists are closed, or `to` has no seat.
  ///
  /// The member whose stream it is, is woken where it waits.
  pub(crate) fn push(
    &self,
    lane: usize,
    entry: &E,
    to: Option<Member>,
    wakes: &mut Wakes,
  ) -> Option<Ticket> {
    let mut board = lock(&self.board);
    if board.closed {
      return None;
    }
    let at = match to {
      Some(member) => Some(board.place_of(member)?),
      None => None,
    };
    let ticket = Ticket(board.count());
    let stamp = self.policy.stamp();
    match at {
      None => board.unassigned.add(lane, ticket, entry.clone(), stamp),
      Some(at) => {
        let waited = board.change(at, |seat| {
          seat.own.add(lane, ticket, entry.clone(), stamp);
          let Place::Queued(join) = seat.place else {
            return None;
          };
          seat.place = Place::Woken;
          wakes.push(seat.waker.clone());
          Some(join)
        });
        if let Some(join) = waited.flatten() {
          board.line.remove(&join);
        }
      }
    }
    board.wake_free(wakes);
    Some(ticket)
  }

  /// `entry` asks, in `lane`, for a member to prepare an item: whoever looks next and finds nothing
  /// else. Its ticket; or none, and nothing is listed, where the lists are closed.
  pub(crate) fn ask(&self, lane: usize, entry: &E, wakes: &mut Wakes) -> Option<Ticket> {
    let mut board = lock(&self.board);
    if board.closed {
      return None;
    }
    let ticket = Ticket(board.count());
    let stamp = self.policy.stamp();
    board.to_prepare.add(lane, ticket, entry.clone(), stamp);
    board.wake_free(wakes);
    Some(ticket)
  }

  /// `me` looks for its next stream: one of its own, or one that no member has, in a lane more
  /// urgent than every lane in which one of its own is listed, as one choice of a lane says; else
  /// one that asks for an item to be prepared, so that what is prepared already goes first. What it
  /// picks leaves its row, and its seat keeps a handle on it, with its ticket, until its next look.
  ///
  /// Where there is nothing, its place joins the back of the line, in this same hold: a listing that
  /// comes next finds it there.
  pub(crate) fn look(&self, me: Member) -> Looked<E> {
    let mut wakes = Wakes::none();
    let mut guard = lock(&self.board);
    let board = &mut *guard;
    let Some(at) = board.place_of(me) else {
      return Looked {
        look: Look::Closed,
        let_go: None,
        wakes,
      };
    };
    board.step_out(at);
    let look = if let Some(look) = board.pick(at, &self.policy, &self.express) {
      look
    } else if let Some(choice) = Choice::of(|_| &board.to_prepare, &self.policy, &self.express)
      && let Some((entry, ticket)) = board.to_prepare.serve(0..N::USIZE, &choice)
    {
      Look::Prepare(entry, ticket)
    } else if board.ended {
      Look::Ended
    } else {
      let join = board.count();
      board.line.insert(join, at);
      board.change(at, |seat| seat.place = Place::Queued(join));
      Look::Waiting
    };
    let holding = match &look {
      Look::Own(entry, ticket) | Look::Unassigned(entry, ticket) | Look::Prepare(entry, ticket) => {
        Some((entry.clone(), *ticket))
      }
      Look::Waiting | Look::Ended | Look::Closed => None,
    };
    let let_go = board
      .change(at, |seat| mem::replace(&mut seat.holding, holding))
      .flatten();
    board.wake_free(&mut wakes);
    Looked {
      look,
      let_go,
      wakes,
    }
  }
}

/// The place that `index` names in a list of places. None where it is past what this machine
/// counts, and so past every width.
fn place(index: MemberIndex) -> Option<usize> {
  usize::try_from(index.get()).ok()
}

#[cfg(test)]
impl<E, N: ArraySize> Lists<E, N> {
  /// The tickets of the unassigned listings: by the lanes, and in their order.
  pub(crate) fn unassigned(&self) -> Vec<Ticket> {
    lock(&self.board).unassigned.tickets()
  }

  /// The tickets of the streams that ask: by the lanes, and in their order.
  pub(crate) fn asked(&self) -> Vec<Ticket> {
    lock(&self.board).to_prepare.tickets()
  }

  /// The tickets of the listings of `me`'s own streams. None where it has no seat.
  pub(crate) fn rows_of(&self, me: Member) -> Vec<Ticket> {
    let board = lock(&self.board);
    let seat = board.place_of(me).and_then(|at| board.seats[at].as_ref());
    seat.map_or_else(Vec::new, |seat| seat.own.tickets())
  }

  /// Whether the lists have ended.
  pub(crate) fn has_ended(&self) -> bool {
    lock(&self.board).ended
  }
}

#[cfg(all(test, not(loom)))]
impl<Q, O, S, N: ArraySize, B: crate::between::Between>
  Lists<crate::entry::Handle<Q, O, S, N, B>, N>
{
  /// Asserts all four lists invariants against `known` stream handles without ever holding L2
  /// across an entry's L1 lock.
  pub(crate) fn audit(
    &self,
    known: &[crate::entry::Handle<Q, O, S, N, B>],
    was_ended: &mut bool,
    context: &str,
  ) {
    let mut listed = Vec::new();
    let mut picked = Vec::new();
    let mut handles = BTreeMap::new();
    for handle in known {
      handles.insert(handle.id(), std::sync::Arc::clone(handle));
    }
    let (board_busy, board_closed) = {
      let board = lock(&self.board);
      let seats = || board.seats.iter().flatten();
      let free = seats().filter(|seat| seat.is_free()).count();
      assert_eq!(board.free, free, "free count mismatch, {context}");
      assert!(
        board.free >= board.unassigned.len + board.to_prepare.len || board.line.is_empty(),
        "a place waits beside an unassigned listing without a free place, {context}"
      );
      let queued = seats().filter(|seat| matches!(seat.place, Place::Queued(_)));
      assert_eq!(
        board.line.len(),
        queued.count(),
        "line length does not match queued seats, {context}"
      );
      for seat in seats() {
        if let Some((stream, ticket)) = &seat.holding {
          picked.push((stream.id(), *ticket));
          handles
            .entry(stream.id())
            .or_insert_with(|| std::sync::Arc::clone(stream));
        }
      }
      let rows = seats()
        .map(|seat| (Some(seat.member), &seat.own))
        .chain([(None, &board.unassigned)]);
      for (whose, rows) in rows {
        let entries = rows.rows.iter().flatten();
        let before = listed.len();
        for (&ticket, (stream, _)) in entries {
          listed.push((stream.id(), ticket, whose));
          handles
            .entry(stream.id())
            .or_insert_with(|| std::sync::Arc::clone(stream));
        }
        assert_eq!(
          rows.len,
          listed.len() - before,
          "row length mismatch, {context}"
        );
      }
      if board.ended {
        assert!(
          board.line.is_empty(),
          "a place waits past the lists' end, {context}"
        );
        assert!(
          *was_ended || board.busy == 0,
          "the lists ended while busy={}, {context}",
          board.busy
        );
        *was_ended = true;
      } else {
        assert!(
          !board.closing || board.busy > 0,
          "closing lists with busy=0 did not end, {context}"
        );
      }
      (board.busy, board.closed)
    };
    if !board_closed {
      for (&id, stream) in &handles {
        let rows: Vec<_> = listed.iter().filter(|listed| listed.0 == id).collect();
        match stream.listing() {
          Some((ticket, to)) => assert!(
            rows == [&(id, ticket, to)] || (rows.is_empty() && picked.contains(&(id, ticket))),
            "listing of {id:?} must be in one row or picked: {rows:?}, {context}"
          ),
          None => {
            assert!(
              rows.is_empty(),
              "stale listing in row for {id:?}: {rows:?}, {context}"
            );
            assert!(
              !stream.wants_a_member(),
              "{id:?} wants a member and is listed nowhere, {context}"
            );
          }
        }
      }
      let busy = handles.values().filter(|stream| stream.is_busy()).count();
      assert_eq!(board_busy, busy, "lists busy count mismatch, {context}");
    }
  }
}

#[cfg(test)]
impl<E, N: ArraySize> Rows<E, N> {
  /// The tickets of its listings: by the lanes, and in their order.
  fn tickets(&self) -> Vec<Ticket> {
    self
      .rows
      .iter()
      .flat_map(|row| row.keys().copied())
      .collect()
  }
}

#[cfg(all(test, not(loom)))]
mod tests;
