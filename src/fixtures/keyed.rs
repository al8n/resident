//! A keyed team on one thread, over the crate's own parts: its stream table, its driver's acts, its
//! flusher's rounds, and its members' loops, each of which a law steps itself.

use core::{
  cell::{Cell, RefCell},
  convert::Infallible,
  future::Future,
  num::NonZeroUsize,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{rc::Rc, sync::Arc as StdArc};

use fairlane::{DefaultPolicy, OwnedPermit, Single};
use hybrid_array::Array;
use smol_bytes::Utf8Bytes;
use typenum::U2;

use super::{Below, Edge, Entry, Filing, LABEL, Log, Stub, Ticket, table::wake};
use crate::{
  Claim, Fate, Fault, Member, OutcomeKind, Stopping, Unanswered,
  cell::LateMarks,
  claim::LateLends,
  driver::{Counted, Enlisted, Letting, OnDriver, Reach, Record, TeamWords},
  flusher::{Flusher, Round, RoundLists, round},
  keyed::{
    Mobility,
    intake::{KeyedIntake, Table},
    ways::Keyed,
  },
  member::{Ask, BuildEnd, CallEnd, Caught, End, Ended, Hands, Loop, Mark, Outbox, Shares},
  park::MemberWaker,
  policy::{TeamClock, TeamPolicy},
  pooled::Envelope,
  quarantine::Quarantine,
  requests::ServiceCell,
  streams::MobilityKind,
  supervisor::MemberKind,
  sync::Arc,
  table::{Shape, Stream, StreamTable},
  ways::Ways as _,
  work::Doors,
};

/// How many items a stream of either lane holds.
pub(crate) const DEPTH: usize = 4;

std::thread_local! {
  /// The parcels that went on this thread, by their ids, in order.
  static GONE: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
  /// How many states went on this thread.
  static KEPT_GONE: Cell<usize> = const { Cell::new(0) };
  /// Whether the next state's `Default`, on this thread, panics.
  static THE_NEXT_DEFAULT_PANICS: Cell<bool> = const { Cell::new(false) };
  /// What each state that goes on this thread runs.
  static AS_A_STATE_GOES: RefCell<Option<Rc<dyn Fn()>>> = const { RefCell::new(None) };
}

/// What a caller sends: a payload that notes on which thread it goes.
pub(crate) struct Parcel {
  pub(crate) id: u64,
  as_it_goes: Option<super::Hook>,
}

impl Parcel {
  /// The payload of the item `id`.
  pub(crate) const fn new(id: u64) -> Self {
    Self {
      id,
      as_it_goes: None,
    }
  }

  /// The same payload, whose drop runs `hook`.
  pub(crate) fn whose_drop(mut self, hook: impl FnOnce() + Send + 'static) -> Self {
    self.as_it_goes = Some(Box::new(hook));
    self
  }
}

impl Drop for Parcel {
  fn drop(&mut self) {
    let _ = GONE.try_with(|gone| gone.borrow_mut().push(self.id));
    if let Some(hook) = self.as_it_goes.take() {
      hook();
    }
  }
}

/// The parcels that went on this thread since the last call, by their ids, in order.
pub(crate) fn parcels_gone() -> Vec<u64> {
  GONE.with(|gone| core::mem::take(&mut *gone.borrow_mut()))
}

/// A stream's state: its `Default` panics, and its drop runs a hook, where a law asked so.
pub(crate) struct Kept(());

impl Default for Kept {
  fn default() -> Self {
    if THE_NEXT_DEFAULT_PANICS.with(|panics| panics.replace(false)) {
      panic!("a stream's `Default` that panics");
    }
    Self(())
  }
}

impl Drop for Kept {
  fn drop(&mut self) {
    let _ = KEPT_GONE.try_with(|gone| gone.set(gone.get() + 1));
    let hook = AS_A_STATE_GOES.try_with(|hook| hook.borrow().clone());
    if let Ok(Some(hook)) = hook {
      hook();
    }
  }
}

/// The next `Default` of a state, on this thread, panics.
pub(crate) fn the_next_default_panics() {
  THE_NEXT_DEFAULT_PANICS.with(|panics| panics.set(true));
}

/// From now on each state that goes on this thread runs `hook`.
pub(crate) fn as_a_state_goes(hook: impl Fn() + 'static) {
  AS_A_STATE_GOES.with(|place| *place.borrow_mut() = Some(Rc::new(hook)));
}

/// How many states went on this thread since the last call.
pub(crate) fn states_gone() -> usize {
  KEPT_GONE.with(|gone| gone.replace(0))
}

/// Nothing that an earlier law of this thread asked for, or noted, stands.
pub(crate) fn forget() {
  parcels_gone();
  states_gone();
  THE_NEXT_DEFAULT_PANICS.with(|panics| panics.set(false));
  AS_A_STATE_GOES.with(|hook| *hook.borrow_mut() = None);
}

/// The table of the tests' keyed teams: keys and scopes of `u8`, two lanes, and a state that rests
/// as `M` says.
pub(crate) type KeyedTable<M, G = Ticket> = Table<u8, u8, Parcel, G, Kept, M, U2>;
/// Its ways.
pub(crate) type KeyedWay<M, G = Ticket> = Keyed<u8, u8, Parcel, G, Kept, M, U2>;
/// An open stream of it.
pub(crate) type KeyedStream<M> = Stream<Parcel, Ticket, <M as Mobility<Kept>>::Rests, U2>;
/// Room for one item of a stream.
pub(crate) type Room = OwnedPermit<Envelope<Parcel, Ticket>, Single, DefaultPolicy<Single>>;
/// A generation of a member's, as the driver reaches it.
pub(crate) type Place = Reach<(), Ticket, Edge<u64>>;
/// How the driver finishes an act of the tests' teams.
pub(crate) type Driving<'a> = OnDriver<'a, Ticket, Edge<u64>, u64>;

const fn at_least_one(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).expect("a count of at least one")
}

/// A table of `width` places, whose runs owe `late` and `lends`, and wake `flusher`. `max_streams`:
/// how many streams may hold a queue at once.
pub(crate) fn table_of<G: Claim, M: Mobility<Kept>>(
  width: usize,
  max_streams: Option<usize>,
  late: &Arc<LateMarks<G::Origin>>,
  lends: &Arc<LateLends<G>>,
  flusher: Waker,
) -> StdArc<KeyedTable<M, G>> {
  let shape = Shape {
    mobility: if M::PINS {
      MobilityKind::Pinned
    } else {
      MobilityKind::Movable
    },
    width: at_least_one(width),
    max_streams: max_streams.map(at_least_one),
    depth: Array([at_least_one(DEPTH); 2]),
    policy: TeamPolicy::new(TeamClock::monotonic(), |_| None, |_| None),
    express: Array([false; 2]),
    plan: (),
  };
  StreamTable::new(shape, Arc::clone(late), Arc::clone(lends), flusher)
}

/// What the reserve of one item asks a table for.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Asks {
  pub(crate) key: u8,
  pub(crate) scope: Option<u8>,
  pub(crate) lane: usize,
  /// Whether the item ends its stream.
  pub(crate) ends: bool,
  /// Whom a placer named.
  pub(crate) placed: Option<Member>,
}

/// An item of `key`, with no scope, in the first lane, which does not end its stream, and which no
/// placer placed.
pub(crate) const fn of(key: u8) -> Asks {
  Asks {
    key,
    scope: None,
    lane: 0,
    ends: false,
    placed: None,
  }
}

impl Asks {
  pub(crate) const fn under(mut self, scope: u8) -> Self {
    self.scope = Some(scope);
    self
  }

  pub(crate) const fn in_lane(mut self, lane: usize) -> Self {
    self.lane = lane;
    self
  }

  pub(crate) const fn ending(mut self) -> Self {
    self.ends = true;
    self
  }

  pub(crate) const fn on(mut self, member: Member) -> Self {
    self.placed = Some(member);
    self
  }
}

/// The table's answer to one reserve, on a caller's thread.
pub(crate) fn lookup<M: Mobility<Kept>>(
  table: &KeyedTable<M>,
  asks: Asks,
) -> Result<KeyedStream<M>, Unanswered<Infallible>> {
  let mut caught = Vec::new();
  let found = table.lookup(
    &StdArc::new(asks.key),
    asks.scope.map(StdArc::new).as_ref(),
    asks.lane,
    asks.ends,
    asks.placed.map(|member| member.index()),
    &mut caught,
  );
  assert!(caught.is_empty(), "no party of a lookup's panics");
  found
}

/// One poll of a reserve of `stream`: its room, where there is some.
pub(crate) fn room<M: Mobility<Kept>>(stream: &KeyedStream<M>) -> Option<Room> {
  let mut reserve = pin!(stream.queue().reserve());
  match reserve
    .as_mut()
    .poll(&mut Context::from_waker(Waker::noop()))
  {
    Poll::Ready(room) => room.ok(),
    Poll::Pending => None,
  }
}

/// Sends the item `id` of a reserve that `asks` made into `stream`, and counts it there. The item's
/// own [`lookup`] answered `stream`, and admitted that one item: each item that is sent has one.
pub(crate) fn send<M: Mobility<Kept>>(
  stream: &KeyedStream<M>,
  asks: Asks,
  id: u64,
  log: &Log,
) -> StdArc<Stub> {
  let (ticket, stub) = Ticket::new(id, log);
  let envelope = Envelope::new(Parcel::new(id), ticket);
  let envelope = if asks.ends {
    envelope.ending()
  } else {
    envelope
  };
  let room = room::<M>(stream).expect("the stream's queue has room");
  assert!(room.send(envelope).is_ok(), "the stream's queue is open");
  wake(stream.committed());
  stub
}

/// What the parties of a law did, but for the marks that say an item began, and for the flushes.
pub(crate) fn story(log: &Log) -> Vec<Entry> {
  log
    .entries()
    .into_iter()
    .filter(|entry| !matches!(entry, Entry::Flush | Entry::Mark(Mark::Begun, _)))
    .collect()
}

/// What the node below files under the item `origin`, the `ordinal`th of a stream in the first lane.
pub(crate) const fn filed(origin: u64, ordinal: u64) -> Filing {
  Filing {
    origin,
    lane: 0,
    ordinal,
  }
}

/// What a story says of `items`, each settled, and then told: its id, its ordinal, and the name of
/// its outcome.
pub(crate) fn told(items: &[(u64, u64, OutcomeKind)]) -> Vec<Entry> {
  items
    .iter()
    .flat_map(|&(id, ordinal, kind)| {
      [
        Entry::Settled(id, kind),
        Entry::Mark(Mark::Settled(Fate::of(kind)), filed(id, ordinal)),
      ]
    })
    .collect()
}

/// A keyed team of two places, on one thread. Its flusher has its clone, and rests.
pub(crate) struct Rig<M: Mobility<Kept>> {
  pub(crate) log: Log,
  pub(crate) below: Below<u64>,
  pub(crate) record: Arc<Record>,
  pub(crate) flusher: Arc<Flusher<Edge<u64>>>,
  generation: u64,
  pub(crate) late: Arc<LateMarks<u64>>,
  pub(crate) lends: Arc<LateLends<Ticket>>,
  pub(crate) quarantine: Arc<Quarantine>,
  pub(crate) table: StdArc<KeyedTable<M>>,
  way: KeyedWay<M>,
  /// The driver's own clone, and its lists.
  driver: Edge<u64>,
  pub(crate) letting: Letting<Ticket, Edge<u64>>,
  pub(crate) caught: Vec<Caught>,
  _input: Counted,
}

impl<M: Mobility<Kept>> Rig<M> {
  /// The team, whose node below has room for eight outputs.
  pub(crate) fn new() -> Self {
    Self::with(None, 8)
  }

  /// The team, of which `max_streams` streams may hold a queue at once, whose node below has `room`.
  pub(crate) fn with(max_streams: Option<usize>, room: usize) -> Self {
    forget();
    let log = Log::default();
    let below = Below::new(room, &log);
    let (record, _input) = Record::new();
    let flusher = Arc::new(Flusher::new());
    assert!(flusher.cell().fill(below.edge()).is_ok());
    let mut caught = Vec::new();
    let generation = flusher
      .advance(&mut caught)
      .expect("a flusher has a first generation");
    let late = Arc::new(LateMarks::new());
    let lends = Arc::new(LateLends::new());
    let table = table_of::<Ticket, M>(2, max_streams, &late, &lends, flusher.waker().clone());
    let mut rig = Self {
      way: Keyed::new(StdArc::clone(&table), Arc::clone(&record)),
      driver: below.edge(),
      log,
      below,
      record,
      flusher,
      generation,
      late,
      lends,
      quarantine: Arc::new(Quarantine::new(8)),
      table,
      letting: Letting::default(),
      caught,
      _input,
    };
    drop(rig.round());
    rig
  }

  /// The item `id` that `asks` names is sent: its stream, and what its test reads of it.
  pub(crate) fn item(&self, asks: Asks, id: u64) -> (KeyedStream<M>, StdArc<Stub>) {
    let stream = lookup::<M>(&self.table, asks).expect("the item has a stream");
    let stub = send::<M>(&stream, asks, id, &self.log);
    (stream, stub)
  }

  /// Runs one act of the driver's.
  pub(crate) fn drive<R>(&mut self, act: impl FnOnce(&KeyedWay<M>, &mut Driving<'_>) -> R) -> R {
    let team = TeamWords {
      flusher: self.flusher.waker(),
      record: &self.record,
      lends: &self.lends,
    };
    let mut acts = Driving::new(
      Some(&mut self.driver),
      team,
      &mut self.letting,
      &mut self.caught,
    );
    act(&self.way, &mut acts)
  }

  /// A generation of `me`'s, spawned and enlisted: as the driver reaches it, and its loop.
  pub(crate) fn member(&mut self, me: Member) -> (Arc<Place>, Runner<M>) {
    let place = Arc::new(Place::new(me, MemberWaker::task(), Arc::new(())));
    let shares = Shares {
      claims: Arc::clone(place.claims()),
      downstream: Arc::clone(place.downstream()),
      request: Arc::clone(place.request()),
      services: Arc::new(ServiceCell::empty()),
      quarantine: Arc::clone(&self.quarantine),
      suspects: self.way.suspects(),
      flusher: self.flusher.waker().clone(),
      late: Arc::clone(&self.late),
      lends: Arc::clone(&self.lends),
      record: Arc::clone(&self.record),
      fingerprint: |_| None,
    };
    let machine = Loop::new(
      me,
      MemberKind::Task,
      Arc::clone(place.words()),
      Waker::from(StdArc::clone(place.waker())),
      self.way.seed(place.cells(), me),
      Hands::new(me, Utf8Bytes::from_static(LABEL), shares),
    );
    let clone = self.driver.clone();
    let flusher = Arc::clone(&self.flusher);
    let enlisted = self.drive(|way, acts| place.enlist(way, flusher.cell(), clone, acts));
    assert!(matches!(enlisted, Enlisted::Done));
    let runner = Runner {
      machine,
      out: Outbox::default(),
      body: None,
    };
    (place, runner)
  }

  /// The driver's reclaim of `place`, whole, with `outcome`: a value of its own, which a law may run
  /// inside another party's call.
  pub(crate) fn reclaimer(
    &self,
    place: &Arc<Place>,
    outcome: Unanswered<Infallible>,
  ) -> impl FnOnce() + Send + 'static + use<M> {
    let place = Arc::clone(place);
    let way = KeyedWay::<M>::new(StdArc::clone(&self.table), Arc::clone(&self.record));
    let mut driver = self.driver.clone();
    let (flusher, record) = (Arc::clone(&self.flusher), Arc::clone(&self.record));
    let lends = Arc::clone(&self.lends);
    move || {
      let (mut letting, mut caught) = (Letting::default(), Vec::new());
      let team = TeamWords {
        flusher: flusher.waker(),
        record: &record,
        lends: &lends,
      };
      let mut acts = Driving::new(Some(&mut driver), team, &mut letting, &mut caught);
      let reclaimed = place.reclaim(&way, Some(outcome), &mut acts);
      assert!(reclaimed.defect.is_none());
      assert!(caught.is_empty());
    }
  }

  /// The driver's `Close`, at a graceful stop.
  pub(crate) fn close(&mut self) {
    self.record.refuse(Unanswered::Stopped(Stopping::Graceful));
    let mut payloads = Vec::new();
    self.drive(|way, acts| way.close(&mut payloads, acts));
    assert!(payloads.is_empty());
  }

  /// One round of the flusher, and what it leaves to its task's guard.
  pub(crate) fn round(&mut self) -> RoundLists<Ticket> {
    let mut lists = RoundLists::new();
    let rested = round::<Ticket, u64, _>(
      &self.flusher,
      self.generation,
      &self.late,
      &self.lends,
      &self.record,
      &mut lists,
      &mut self.caught,
    );
    assert_eq!(rested, Round::Rest);
    lists
  }
}

/// One call of a member's body, for one item.
pub(crate) struct Call<'c> {
  /// The item's id.
  pub(crate) id: u64,
  /// Whether it ends its stream.
  pub(crate) last: bool,
  pub(crate) doors: &'c mut dyn Doors<u64, u64>,
}

/// What a call answers.
pub(crate) type Worked = Result<(), Fault<&'static str>>;

/// A body that answers its item with its id.
pub(crate) fn answers(call: Call<'_>) -> Worked {
  assert!(call.doors.answer(0, call.id).is_ok());
  Ok(())
}

/// A member's loop, whose runner a law is.
pub(crate) struct Runner<M: Mobility<Kept>> {
  machine: Loop<KeyedIntake<u8, u8, Parcel, Ticket, Kept, M, U2>, Edge<u64>, u64>,
  /// What the loop told so far.
  pub(crate) out: Outbox,
  /// What the member's body keeps, where a law gave it something: it goes with the body's state.
  pub(crate) body: Option<super::DropsWith>,
}

impl<M: Mobility<Kept>> Runner<M> {
  /// Steps the loop until it parks, or ends: `work` is its body's call.
  pub(crate) fn run(&mut self, mut work: impl FnMut(Call<'_>) -> Worked) -> Option<End> {
    loop {
      match self.machine.step(&mut self.out) {
        Ask::Go | Ask::Yield => {}
        Ask::Park => return None,
        Ask::Build => self.machine.built(BuildEnd::Built),
        Ask::Call => {
          let worked = {
            let mut lent = self.machine.lend().expect("a call has its turn");
            let last = lent.is_last();
            let (items, _, doors) = lent.split();
            work(Call {
              id: items[0].id,
              last,
              doors,
            })
          };
          self.machine.called(CallEnd::Ended(Ended::returned(worked)));
        }
        Ask::DropState => {
          drop(self.body.take());
          self.machine.state_dropped();
        }
        Ask::End(end) => return Some(end),
      }
    }
  }

  /// Makes `steps` steps, none of which asks anything of its runner.
  pub(crate) fn steps(&mut self, steps: usize) {
    for _ in 0..steps {
      assert_eq!(self.machine.step(&mut self.out), Ask::Go);
    }
  }
}
