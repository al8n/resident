//! The windows of a whole pipelined team, over random acts: whole turns of whole members, with other
//! parties' acts inside their bodies' calls.

use core::{
  cell::{Cell, RefCell},
  convert::Infallible,
  mem,
  panic::AssertUnwindSafe,
};
use std::{
  collections::{BTreeMap, BTreeSet},
  panic::{catch_unwind, panic_any},
  sync::{Arc, Mutex},
};

use proptest::prelude::*;

use super::{Fact, Look, Stream, lost, wake};
use crate::{
  Displacement, Fate, Fault, Member, OutcomeKind, Stopping, Unanswered,
  entry::{Hears as _, Made, Room},
  envelope::Envelope,
  fixtures::{
    Crash, DropsWith, Entry as Logged, Log, Stub, Ticket, keyed::Call, keyed::Parcel,
    keyed::PipelinedRig, keyed::Place, keyed::Prepared, keyed::Runner, keyed::Takes, keyed::Window,
    keyed::Worked, keyed::lookup, keyed::of, keyed::room, keyed::the_next_default_panics,
    table::member,
  },
  keyed::Movable,
  member::{End, Mark},
  sync::lock,
  ways::Ways as _,
};

type Run = Runner<Takes<Movable>>;

/// An item that was sent: its stream, whether it ends it, and what its caller reads.
struct Sent {
  stream: u64,
  last: bool,
  stub: Arc<Stub>,
}

/// One standing member slot holding its identity and place cell.
type StandingSlot = RefCell<Option<(Member, Arc<Place>)>>;

/// A pipelined team, and what the law itself knows of it. Its bodies' calls let other parties act
/// inside them, so each word of it is a cell.
struct World {
  /// How many items a window holds.
  ahead: usize,
  rig: RefCell<PipelinedRig<Movable>>,
  log: Log,
  /// Who stands at each place.
  standing: [StandingSlot; 2],
  generation: [Cell<u64>; 2],
  /// Every generation whose loop has not ended, but for those inside a call.
  runners: RefCell<BTreeMap<(u32, u64), Run>>,
  streams: RefCell<BTreeMap<u64, Stream>>,
  /// The streams of the items that were sent, and are not counted yet.
  uncounted: RefCell<Vec<Stream>>,
  sent: RefCell<BTreeMap<u64, Sent>>,
  next: Cell<u64>,
  dice: Cell<u64>,
  /// How many values the `prepare`s made; and of which items they went.
  made: Cell<usize>,
  dropped: Arc<Mutex<Vec<u64>>>,
  /// The items that were advanced, in order.
  advanced: RefCell<Vec<u64>>,
  /// How often each item was prepared.
  prepared: RefCell<BTreeMap<u64, usize>>,
  /// The items whose `prepare` made something, or a fault, and that nobody has advanced.
  rests: RefCell<BTreeSet<u64>>,
  /// How many calls are open, one inside another.
  depth: Cell<usize>,
  stop: RefCell<Option<Stopping>>,
  swept: Cell<bool>,
  /// The first assertion that failed, wherever it did: a runner catches what its body panics with.
  broken: RefCell<Option<String>>,
}

impl World {
  fn new(ahead: usize, dice: u64) -> Self {
    let rig = PipelinedRig::<Movable>::ahead(ahead);
    let log = rig.log.clone();
    Self {
      ahead,
      rig: RefCell::new(rig),
      log,
      standing: [const { RefCell::new(None) }; 2],
      generation: [const { Cell::new(0) }; 2],
      runners: RefCell::default(),
      streams: RefCell::default(),
      uncounted: RefCell::default(),
      sent: RefCell::default(),
      next: Cell::new(10),
      dice: Cell::new(dice | 1),
      made: Cell::new(0),
      dropped: Arc::default(),
      advanced: RefCell::default(),
      prepared: RefCell::default(),
      rests: RefCell::default(),
      depth: Cell::new(0),
      stop: RefCell::new(None),
      swept: Cell::new(false),
      broken: RefCell::new(None),
    }
  }

  /// Runs `asserts`, and keeps the first failure for the law's own frame.
  fn check(&self, asserts: impl FnOnce()) {
    if let Err(payload) = catch_unwind(AssertUnwindSafe(asserts)) {
      let why = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default();
      self.broken.borrow_mut().get_or_insert(why);
    }
  }

  /// Fails, outside of every call, where an assertion did.
  fn stands_whole(&self) {
    if self.depth.get() == 0
      && let Some(why) = self.broken.borrow_mut().take()
    {
      panic!("{why}");
    }
  }

  /// A number below `n`.
  fn roll(&self, n: u64) -> u64 {
    let mut x = self.dice.get();
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.dice.set(x);
    (x >> 11) % n
  }

  fn act(&self, op: u64) {
    self.check(|| self.does(op));
    self.stands_whole();
  }

  /// One act: `op` names it, and at which place.
  fn does(&self, op: u64) {
    let at = (op / 64) as usize % 2;
    match op % 32 {
      0..=9 => self.send(false),
      10..=11 => self.send(true),
      12..=13 => self.count(),
      14..=21 => self.run(at),
      22..=23 => self.give_up(),
      24 if self.roll(2) == 0 => self.reclaim(at, lost()),
      24 => the_next_default_panics(),
      25..=27 => self.enlist(at),
      28 => {
        let standing = self.standing[at].borrow().as_ref().map(|(me, _)| *me);
        if let Some(me) = standing {
          let _ = self
            .rig
            .borrow_mut()
            .drive(|way, acts| way.pass_over(&(), me, acts));
        }
      }
      29 if self.roll(2) == 0 => self.gone(),
      29 => {
        let sent = self.sent.borrow();
        let open: Vec<_> = sent
          .values()
          .filter(|one| one.stub.outcome().is_none())
          .collect();
        if !open.is_empty() {
          open[self.roll(open.len() as u64) as usize].stub.let_go();
        }
      }
      30 => {
        if self.roll(8) == 0 {
          self.stops();
        }
      }
      _ => drop(self.rig.borrow_mut().round()),
    }
    self.lets_go();
    self.holds();
  }

  /// What the driver's acts left is let go behind each step, as its loop does.
  fn lets_go(&self) {
    let left = mem::take(&mut self.rig.borrow_mut().letting);
    drop(left);
  }

  /// An item of one of three keys, sent; `late`: it is counted at a later act.
  fn send(&self, late: bool) {
    let key = self.roll(3) as u8;
    let ends = self.roll(6) == 0;
    let mut asks = of(key);
    if ends {
      asks = asks.ending();
    }
    let on = self.roll(4) as usize;
    if on < 2
      && let Some((me, _)) = &*self.standing[on].borrow()
    {
      asks = asks.on(*me);
    }
    let table = Arc::clone(&self.rig.borrow().table);
    let Ok(stream) = lookup::<Movable, Window>(&table, asks) else {
      return;
    };
    let named = stream.id().get();
    self
      .streams
      .borrow_mut()
      .entry(named)
      .or_insert_with(|| stream.clone());
    let Some(room) = room::<Movable, Window>(&stream) else {
      if stream.unsent(ends) {
        table.dropped(stream.id(), ends, &mut Vec::new());
      }
      return;
    };
    let id = self.next.get();
    self.next.set(id + 1);
    let (ticket, stub) = Ticket::new(id, &self.log);
    let envelope = Envelope::new(Parcel::new(id), ticket);
    let envelope = if ends { envelope.ending() } else { envelope };
    assert!(room.send(envelope).is_ok());
    self.sent.borrow_mut().insert(
      id,
      Sent {
        stream: named,
        last: ends,
        stub,
      },
    );
    if late {
      self.uncounted.borrow_mut().push(stream);
    } else {
      wake(stream.committed());
    }
  }

  /// The oldest item that was sent, and not counted yet, is counted.
  fn count(&self) {
    let stream = {
      let mut uncounted = self.uncounted.borrow_mut();
      if uncounted.is_empty() {
        None
      } else {
        Some(uncounted.remove(0))
      }
    };
    if let Some(stream) = stream {
      wake(stream.committed());
    }
  }

  fn give_up(&self) {
    let key = Arc::new(self.roll(3) as u8);
    let table = Arc::clone(&self.rig.borrow().table);
    let _ = table.give_up(&key, None, &mut Vec::new());
  }

  /// The next generation of an empty place.
  fn enlist(&self, at: usize) {
    if self.standing[at].borrow().is_some() || self.stop.borrow().is_some() {
      return;
    }
    let generation = self.generation[at].get();
    self.generation[at].set(generation + 1);
    let me = member(at as u32, generation);
    let (place, runner) = self.rig.borrow_mut().member(me);
    self
      .runners
      .borrow_mut()
      .insert((at as u32, generation), runner);
    *self.standing[at].borrow_mut() = Some((me, place));
  }

  fn reclaim(&self, at: usize, why: Unanswered<Infallible>) {
    let Some((_, place)) = self.standing[at].borrow_mut().take() else {
      return;
    };
    let reclaim = self.rig.borrow().reclaimer(&place, why);
    reclaim();
  }

  /// The driver's order at each stop: what is refused; the close; and, of an abort, the sweep.
  fn stops(&self) {
    if self.stop.borrow().is_some() {
      return;
    }
    let how = if self.roll(3) == 0 {
      Stopping::Aborting
    } else {
      Stopping::Graceful
    };
    *self.stop.borrow_mut() = Some(how);
    if how == Stopping::Graceful {
      self.rig.borrow_mut().close();
    } else {
      let stopped = Unanswered::Stopped(Stopping::Aborting);
      let mut rig = self.rig.borrow_mut();
      rig.record.refuse(stopped.clone());
      let mut payloads = Vec::new();
      rig.drive(|way, acts| way.close(&mut payloads, acts));
      assert!(payloads.is_empty());
      rig.drive(|way, acts| way.sweep(&stopped, acts));
      self.swept.set(true);
    }
  }

  /// Runs the generation that stands at `at` until it parks, or ends.
  fn run(&self, at: usize) {
    let me = self.standing[at].borrow().as_ref().map(|(me, _)| *me);
    if let Some(me) = me {
      self.runs((me.index().get(), me.generation().get()));
    }
  }

  /// Runs every generation that stands no more.
  fn gone(&self) {
    let old: Vec<_> = self
      .runners
      .borrow()
      .keys()
      .copied()
      .filter(|named| !self.stands(*named))
      .collect();
    for named in old {
      self.runs(named);
    }
  }

  fn stands(&self, named: (u32, u64)) -> bool {
    self.standing[named.0 as usize]
      .borrow()
      .as_ref()
      .is_some_and(|(me, _)| me.generation().get() == named.1)
  }

  /// Runs one generation until it parks, or ends: the driver reclaims one that ended, and stands.
  fn runs(&self, named: (u32, u64)) {
    let Some(mut runner) = self.runners.borrow_mut().remove(&named) else {
      return;
    };
    self.depth.set(self.depth.get() + 1);
    let end = runner.run(
      |call| self.prepare(call),
      |call, made| self.advance(call, made),
    );
    self.depth.set(self.depth.get() - 1);
    let Some(end) = end else {
      self.runners.borrow_mut().insert(named, runner);
      return;
    };
    if self.stands(named) {
      let stopped = self.stop.borrow().map(Unanswered::Stopped);
      let exits = matches!(end, End::Stated(Fact::Exited { .. }));
      assert!(
        !exits || stopped.is_some(),
        "an open team's member goes on: {end:?}"
      );
      assert!(
        end != End::Quiet,
        "a generation that stands ends with a word"
      );
      self.reclaim(
        named.0 as usize,
        match stopped {
          Some(why) if exits => why,
          _ => lost(),
        },
      );
    }
    drop(runner);
  }

  /// Other parties act inside a call.
  fn others(&self) {
    if self.depth.get() > 3 {
      return;
    }
    while self.roll(3) == 0 {
      let op = self.roll(1 << 20);
      self.act(op);
    }
  }

  fn prepare(&self, call: Call<'_>) -> Prepared {
    let id = call.id;
    *self.prepared.borrow_mut().entry(id).or_default() += 1;
    self.others();
    match self.roll(16) {
      0 => {
        self.rests.borrow_mut().insert(id);
        return Err(Fault::Recoverable("a fault"));
      }
      1 => return Err(Fault::Fatal("gone")),
      2 => panic_any(Crash),
      _ => {}
    }
    self.made.set(self.made.get() + 1);
    let dropped = Arc::clone(&self.dropped);
    self.rests.borrow_mut().insert(id);
    Ok(DropsWith::new(move || dropped.lock().unwrap().push(id)))
  }

  fn advance(&self, call: Call<'_>, made: Made<Ticket, DropsWith>) -> Worked {
    let id = call.id;
    self.rests.borrow_mut().remove(&id);
    self.check(|| {
      assert!(
        self.prepared.borrow().contains_key(&id),
        "{id} is advanced, and was not prepared"
      );
      assert!(
        !self.advanced.borrow().contains(&id),
        "{id} is advanced twice"
      );
      match made {
        Ok(made) => {
          drop(made);
          assert_eq!(
            self.dropped.lock().unwrap().last(),
            Some(&id),
            "the value is the item's own"
          );
        }
        Err(fault) => assert_eq!(fault, "a fault"),
      }
    });
    self.advanced.borrow_mut().push(id);
    self.others();
    match self.roll(20) {
      0 => return Err(Fault::Fatal("gone")),
      1 => panic_any(Crash),
      2 => call.doors.give_up_stream(),
      3 => return Err(Fault::Recoverable("a fault")),
      4 => return Ok(()),
      _ => {}
    }
    let _ = call.doors.answer(0, id);
    Ok(())
  }

  /// What holds between any two acts.
  fn holds(&self) {
    let rig = self.rig.borrow();
    rig.table.audit();
    let mut asking = 0;
    for (id, stream) in self.streams.borrow().iter() {
      let words = lock(&stream.words);
      let window = &words.between.window;
      let (open, cells, take, ended) = window.words();
      let (waits, interrupted) = (window.waits(), window.cause().is_some());
      asking += usize::from(words.asked.is_some());
      if words.closed {
        assert_eq!(
          window.prepared(),
          0,
          "stream {id}: closed, and something is prepared"
        );
        assert!(!waits, "stream {id}: closed, and an item waits");
        assert!(words.asked.is_none(), "stream {id}: closed, and it asks");
        assert!(
          interrupted,
          "stream {id}: closed, and its window is not interrupted"
        );
      } else {
        assert!(
          !interrupted,
          "stream {id}: open, and its window is interrupted"
        );
        assert_eq!(
          open, words.first,
          "stream {id}: its window knows whether it is first"
        );
        let sent = self.sent.borrow();
        let own = self
          .rests
          .borrow()
          .iter()
          .filter(|item| sent[item].stream == *id)
          .count();
        assert_eq!(
          window.prepared(),
          own,
          "stream {id}: how many of its items are prepared"
        );
        assert!(
          cells + usize::from(take) <= self.ahead,
          "stream {id}: more than its window"
        );
        let should = open && !take && (waits || (words.queued > 0 && cells < self.ahead && !ended));
        assert_eq!(
          words.asked.is_some(),
          should,
          "stream {id}: it asks, {:?}, as it should, {should}",
          words.asked
        );
        assert!(
          words.listing.is_some() || !words.wants(),
          "stream {id}: it has work, and is not listed"
        );
        let worked = self
          .advanced
          .borrow()
          .iter()
          .any(|item| sent[item].stream == *id);
        if words.total.is_some() && worked && matches!(words.room, Room::Empty) {
          assert!(
            words.queued == 0 && !words.between.window.holds(),
            "stream {id}: its state went before its last item"
          );
        }
      }
    }
    if rig.table.lists.has_ended() {
      for (id, stream) in self.streams.borrow().iter() {
        let words = lock(&stream.words);
        assert!(
          words.closed
            || (words.queued == 0 && !words.between.window.holds() && !words.unfinished()),
          "stream {id}: the lists have ended over it, and it has work, or is owed its finish"
        );
      }
    }
    // The lists hold each ask that no member has picked.
    let listed = rig.table.lists.preparable();
    assert!(
      listed <= asking,
      "{listed} asks are listed, and {asking} streams ask"
    );
  }

  /// The team ends, as its driver ends it.
  fn finish(self) {
    if self.stop.borrow().is_none() {
      self.stops();
    }
    let mut rounds = 0;
    loop {
      rounds += 1;
      assert!(rounds < 400, "the team does not end");
      self.count();
      self.run(0);
      self.run(1);
      self.gone();
      self.stands_whole();
      self.holds();
      drop(self.rig.borrow_mut().round());
      if self.standing.iter().all(|place| place.borrow().is_none()) && !self.swept.get() {
        // No member is left that a graceful stop waits for: what is left is settled so.
        let stopped = Unanswered::Stopped(Stopping::Graceful);
        self
          .rig
          .borrow_mut()
          .drive(|way, acts| way.sweep(&stopped, acts));
        self.swept.set(true);
        self.holds();
      }
      if self.runners.borrow().is_empty() && self.uncounted.borrow().is_empty() && self.swept.get()
      {
        break;
      }
    }
    drop(self.rig.borrow_mut().round());
    drop(self.rig.borrow_mut().round());
    self.lets_go();
    self.stands_whole();
    assert!(
      matches!(
        self.rig.borrow().table.lists.look(member(0, 9)).look,
        Look::Closed
      ),
      "the lists are closed"
    );
    self.read();
  }

  /// What every party read, once the team has ended.
  fn read(&self) {
    let story = self.log.entries();
    let sent = self.sent.borrow();
    for (id, item) in sent.iter() {
      let outcomes = item.stub.outcomes();
      assert_eq!(outcomes.len(), 1, "{id}: {outcomes:?}");
      let kind = match &outcomes[0] {
        Ok(_) => OutcomeKind::Answered,
        Err(why) => why.kind(),
      };
      assert_ne!(
        kind,
        OutcomeKind::Dropped,
        "{id} has the guard's own answer"
      );
      let marks: Vec<_> = story
        .iter()
        .filter_map(|entry| match entry {
          Logged::Mark(mark, filing) if filing.origin == *id => Some(*mark),
          _ => None,
        })
        .collect();
      let fate = if kind == OutcomeKind::Answered {
        Fate::Whole
      } else {
        Fate::GivenUp(kind)
      };
      let settles = marks
        .iter()
        .filter(|mark| matches!(mark, Mark::Settled(_)))
        .count();
      assert_eq!(settles, 1, "{id} ({kind:?}): {marks:?}");
      assert!(
        matches!(marks.last(), Some(Mark::Settled(told)) if *told == fate),
        "{id} ({kind:?}): {marks:?}"
      );
      for pair in marks.windows(2) {
        assert!(
          matches!(
            pair,
            [Mark::Begun, Mark::Requeued | Mark::Settled(_)]
              | [Mark::Requeued, Mark::Begun | Mark::Settled(_)]
          ),
          "{id}: {marks:?}"
        );
      }
      let settled = story
        .iter()
        .position(|e| matches!(e, Logged::Settled(i, _) if i == id));
      let told = story
        .iter()
        .position(|e| matches!(e, Logged::Mark(Mark::Settled(_), filing) if filing.origin == *id));
      assert!(settled < told, "{id} is told before it is settled");
      if let Some(n) = self.prepared.borrow().get(id) {
        assert!(*n <= 2, "{id} was prepared {n} times");
      }
      // None in front of a last item reads that its stream ended.
      if let Err(Unanswered::Displaced(Displacement::Ended)) = &outcomes[0] {
        assert!(
          sent
            .iter()
            .any(|(other, one)| one.stream == item.stream && one.last && other < id),
          "{id} reads that its stream ended, and no last item stands in front of it"
        );
      }
    }
    // Each stream's items are advanced in the stream's order.
    let mut last: BTreeMap<u64, u64> = BTreeMap::new();
    for id in self.advanced.borrow().iter() {
      assert!(
        last
          .insert(sent[id].stream, *id)
          .is_none_or(|before| before < *id),
        "{id} came too late"
      );
    }
    // What was made of an item went once.
    let mut dropped = self.dropped.lock().unwrap().clone();
    dropped.sort_unstable();
    assert_eq!(
      dropped.len(),
      self.made.get(),
      "each value that was made is gone: {dropped:?}"
    );
    // A stream that took an item ended once, behind the last mark of its items.
    for (named, stream) in self.streams.borrow().iter() {
      let of = |origin: &u64| sent[origin].stream == *named;
      let last = story
        .iter()
        .rposition(|e| matches!(e, Logged::Mark(_, f) if of(&f.origin)));
      let ends: Vec<_> = story
        .iter()
        .enumerate()
        .filter(|(_, e)| matches!(e, Logged::Ended(_, f) if of(&f.origin)))
        .map(|(at, _)| at)
        .collect();
      match last {
        Some(last) => {
          assert_eq!(ends.len(), 1, "stream {named} ended {ends:?}");
          assert!(ends[0] > last, "stream {named} has a mark behind its end");
        }
        None => assert!(
          ends.is_empty(),
          "stream {named} took nothing, and is told of"
        ),
      }
      let words = lock(&stream.words);
      assert!(
        words.closed && !words.between.window.holds(),
        "stream {named}: something is left"
      );
      assert!(words.asked.is_none(), "stream {named}: it asks yet");
    }
  }
}

/// A team of two members, whose windows hold `ahead` items each, over `ops`.
fn play(ahead: usize, dice: u64, ops: &[u64]) {
  let world = World::new(ahead, dice);
  world.enlist(0);
  world.enlist(1);
  for op in ops {
    world.act(*op);
  }
  world.finish();
}

proptest! {
  /// Whatever the producers, the callers, two members, their bodies and the driver do, in whatever
  /// order, and inside whose call: a stream asks exactly where an item is to be prepared, and there
  /// is room; a closed one holds nothing; the lists do not end over work, nor over a stream that is
  /// owed its `finish`; a stream's state goes behind its last item, at a stop; and each item is
  /// advanced in its stream's order, reads one outcome that names its cause, and is told of it last.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn the_windows_hold_over_random_doors(
    ahead in 1_usize..4,
    dice in any::<u64>(),
    ops in proptest::collection::vec(0_u64..1 << 20, 0..80),
  ) {
    play(ahead, dice, &ops);
  }
}
