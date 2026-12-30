//! A keyed stream's queue and its words, over a real channel: no lock spans the two, so the order
//! of the acts on each side decides. A take, or a send, against the stream's close; and a send
//! against a graceful stop. Then a mark that waits for the act in flight at its member's reclaim, and
//! the end of its stream.

use core::{
  future::Future,
  num::NonZeroUsize,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::sync::{
  Arc as StdArc, Mutex as StdMutex,
  atomic::{AtomicUsize, Ordering},
};

use fairlane::{DefaultPolicy, OwnedPermit, SendError, Single};
use hybrid_array::Array;
use loom::{sync::Arc, thread};
use typenum::U1;

use super::model_with_branches;
use crate::{
  Claim, Displacement, Downstream, DownstreamClosed, Fate, Member, Outcome, OutcomeKind, Parent,
  acts::{Acts, work_off},
  after::{After, Ending, Spent, Wakes},
  between::{Lifts, Straight},
  catch::Caught,
  cell::{Back, LateMarks, Moved, Owed, Taken},
  claim::{Guarded, LateLends},
  driver::{Letting, OnDriver, Reach, TeamWords},
  entry::Checked,
  envelope::Envelope,
  fixtures::{table::A, table::Marble, table::at, table::checked_in, table::lost, table::wake},
  flusher::{Flusher, RoundLists, round},
  keyed::{Movable, intake::RestedAs, intake::Table, ways::Keyed},
  lists::{Look, Ticket},
  park::MemberWaker,
  policy::{TeamClock, TeamPolicy},
  record::Record,
  streams::MobilityKind,
  sync::lock,
  table::{Fates, Shape, Stream, StreamTable, open_from},
  ways::Ways as _,
};

/// The key of every model's stream.
const K: u8 = 1;

/// How many branches one execution may have: a channel takes more steps than loom's default allows.
pub(super) const BRANCHES: usize = 10_000;

/// A claim that counts its settlement, and notes what it read, filed under its item's ordinal.
pub(super) struct Tally {
  origin: u8,
  settled: StdArc<AtomicUsize>,
  /// The log's lock is std's, held for one push: no part of what loom explores.
  reads: StdArc<StdMutex<Vec<OutcomeKind>>>,
}

impl Claim for Tally {
  type Answer = ();
  type Fault = ();
  type Origin = u8;

  fn origin(&self) -> u8 {
    self.origin
  }

  fn settle(self, outcome: Outcome<(), ()>) {
    self.settled.fetch_add(1, Ordering::SeqCst);
    self.reads.lock().unwrap().push(outcome.kind());
  }
}

/// The table of every model, and its driver's ways over it.
type OneLane<B = Straight> = Table<u8, u8, (), Tally, Marble, Movable, U1, B>;
type Way = Keyed<u8, u8, (), Tally, Marble, Movable, U1>;
pub(super) type Open<B = Straight> = Stream<(), Tally, RestedAs<Tally, Marble, Movable>, U1, B>;
type Permit = OwnedPermit<Envelope<(), Tally>, Single, DefaultPolicy<Single>>;

/// One model's team, whose member A is enlisted and seated, and what became of its items. The
/// counts are std's: they are no part of what loom explores.
pub(super) struct Play<B: Lifts<(), Tally> + 'static = Straight> {
  pub(super) table: StdArc<OneLane<B>>,
  late: Arc<LateMarks<u8>>,
  pub(super) lends: Arc<LateLends<Tally>>,
  /// How many items the model sends.
  items: usize,
  settled: StdArc<AtomicUsize>,
  reads: StdArc<StdMutex<Vec<OutcomeKind>>>,
  /// How many sends handed their item back.
  refused: AtomicUsize,
  /// How many marks were told, each counted before it is told.
  marks: AtomicUsize,
  /// How many times the stream's fate came; and how many of those came before the last mark.
  endings: AtomicUsize,
  early: AtomicUsize,
}

impl Play {
  /// The team of a model that has no flusher.
  fn new(items: usize) -> Self {
    Self::waking(items, Waker::noop().clone())
  }

  /// The team, whose flusher `flusher` wakes. A stream's queue holds the model's items.
  fn waking(items: usize, flusher: Waker) -> Self {
    Self::planned(items, (), flusher)
  }

  /// A's look: the stream of its own that it picks, with its ticket.
  fn look(&self) -> (Open, Ticket) {
    match self.picks() {
      Look::Own(stream, ticket) => (stream, ticket),
      Look::Unassigned(..) | Look::Prepare(..) | Look::Waiting | Look::Ended | Look::Closed => {
        panic!("A's stream is listed with it")
      }
    }
  }

  /// A takes the item that it picked under `ticket`: its claim, where one came.
  fn take(&self, stream: &Open, ticket: Ticket) -> Taking {
    let (checked, ordinal, wakes) = stream.check_out(A, ticket);
    wake(wakes);
    let Checked::Work(rests) = checked else {
      return Taking::Nothing;
    };
    assert!(rests.is_none(), "no model's stream has a state");
    let (mut popped, mut caught) = (Vec::new(), Vec::new());
    stream.queue().pop(&mut popped, &mut caught);
    let claim = popped.pop().and_then(|received| {
      let is_own = Some(received.ordinal()) == ordinal;
      let ((), claim, origin) = open_from(stream, received);
      if is_own {
        return Some(claim);
      }
      // As the intake does: an item behind the one that the close drained reads what closed the
      // stream.
      let (kept, mut after) = (((), claim, origin), After::default());
      self
        .table
        .hand_over(stream, kept, Wakes::none(), &mut after, &mut caught);
      after.let_go(&mut caught);
      None
    });
    assert!(caught.is_empty());
    Taking::Turn(claim)
  }

  /// A's step: it takes what it picked under `ticket`, works it, and checks in.
  fn work(&self, stream: &Open, ticket: Ticket) {
    let Taking::Turn(claim) = self.take(stream, ticket) else {
      return;
    };
    let mut acts = Finishes::new(self);
    if let Some(claim) = claim {
      let (owed, after) = claim.settle_for_mark(
        Outcome::Answered(()),
        &crate::team::Tally::new(),
        true,
        &mut acts.caught,
      );
      acts.tell(owed);
      after.finish::<Tally>(&mut acts);
    }
    let (_, _, ending) = checked_in(stream.check_in(A, None, false));
    if let Some(ending) = ending {
      acts.tell(Owed::Ended(ending));
    }
    assert!(acts.caught.is_empty());
  }
}

impl<B: Lifts<(), Tally> + 'static> Play<B> {
  /// The team, each of whose streams is given `plan`, for what stands between its queue and its
  /// turns, and whose flusher `flusher` wakes.
  pub(super) fn planned(items: usize, plan: B::Plan, flusher: Waker) -> Self {
    let (late, lends) = (Arc::new(LateMarks::new()), Arc::new(LateLends::new()));
    let shape = Shape {
      mobility: MobilityKind::Movable,
      width: NonZeroUsize::MIN,
      max_streams: None,
      released_scopes: 0,
      depth: Array([NonZeroUsize::new(items).expect("a model of at least one item")]),
      policy: TeamPolicy::new(TeamClock::monotonic(), |_| None, |_| None),
      express: Array([false]),
      plan,
    };
    let table = StreamTable::new(shape, Arc::clone(&late), Arc::clone(&lends), flusher);
    wake(table.lists.open(A, Waker::noop().clone()));
    lock(&table.streams).enlisted(A);
    Self {
      table,
      late,
      lends,
      items,
      settled: StdArc::new(AtomicUsize::new(0)),
      reads: StdArc::new(StdMutex::new(Vec::new())),
      refused: AtomicUsize::new(0),
      marks: AtomicUsize::new(0),
      endings: AtomicUsize::new(0),
      early: AtomicUsize::new(0),
    }
  }

  /// A reserve of the key's stream, with its permit. `placed`: whose stream it is, where it opens as
  /// a member's.
  pub(super) fn reserve(&self, placed: Option<Member>) -> (Open<B>, Permit) {
    let placed = placed.map(|member| member.index());
    let stream = self
      .table
      .lookup(&StdArc::new(K), None, 0, false, placed, &mut Vec::new())
      .expect("the key's stream takes the item");
    let permit = {
      let mut reserve = pin!(stream.queue().reserve());
      let mut cx = Context::from_waker(Waker::noop());
      match reserve.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(permit)) => permit,
        Poll::Ready(Err(_)) | Poll::Pending => panic!("the queue has room for every item"),
      }
    };
    (stream, permit)
  }

  /// Sends the item `origin` of `stream`, and counts it there. Whether its queue took it.
  pub(super) fn send(&self, stream: &Open<B>, permit: Permit, origin: u8) -> bool {
    let claim = Tally {
      origin,
      settled: StdArc::clone(&self.settled),
      reads: StdArc::clone(&self.reads),
    };
    match permit.send(Envelope::new((), claim)) {
      Ok(()) => {
        wake(stream.committed());
        true
      }
      Err(SendError(envelope)) => {
        let ((), claim, _) = envelope.open();
        drop(claim.into_claim(&mut Vec::new()));
        self.refused.fetch_add(1, Ordering::SeqCst);
        false
      }
    }
  }

  /// What A's look picks.
  pub(super) fn picks(&self) -> Look<Open<B>> {
    let looked = self.table.lists.look(A);
    wake(looked.wakes);
    drop(looked.let_go);
    looked.look
  }

  /// `stream` is given up by a runner that finishes what the act leaves.
  pub(super) fn give_up(&self, stream: &Open<B>) {
    let mut acts = Finishes::new(self);
    let ((), after) = self.table.act(
      |streams| {
        let deferred = streams.interrupt(stream.id(), Displacement::Withdrawn, None);
        ((), deferred)
      },
      Fates::Own,
      &mut acts.caught,
    );
    after.finish::<Tally>(&mut acts);
    assert!(acts.caught.is_empty());
  }

  /// What waits in the late lends is worked off, as a round of the flusher does it.
  pub(super) fn works_off(&self) {
    let mut acts = Finishes::new(self);
    work_off(
      &mut acts,
      &self.lends,
      &crate::team::Tally::new(),
      usize::MAX,
    );
    assert!(acts.caught.is_empty());
  }

  /// What the items' claims read so far, in order.
  pub(super) fn reads(&self) -> Vec<OutcomeKind> {
    self.reads.lock().unwrap().clone()
  }

  /// The stream's fate came.
  fn hear(&self, _: &Ending<u8>) {
    self.endings.fetch_add(1, Ordering::SeqCst);
    if self.marks.load(Ordering::SeqCst) != self.items {
      self.early.fetch_add(1, Ordering::SeqCst);
    }
  }

  /// Every item was settled once, or handed back to its sender; and the stream's fate came once,
  /// after every mark, where any item was settled.
  pub(super) fn ends_well(&self) {
    let settled = self.settled.load(Ordering::SeqCst);
    assert_eq!(settled + self.refused.load(Ordering::SeqCst), self.items);
    assert_eq!(
      self.endings.load(Ordering::SeqCst),
      usize::from(settled > 0)
    );
    assert_eq!(self.early.load(Ordering::SeqCst), 0);
  }
}

/// What a check-out of A's brings.
enum Taking {
  /// Nothing: the ticket is worth nothing any more.
  Nothing,
  /// The stream, for one turn: with its item's claim, where whoever closed the stream left it.
  Turn(Option<Guarded<Tally>>),
}

/// How a runner of a model's finishes an act of the table's: it counts each mark, and each fate, in
/// place of telling it.
pub(super) struct Finishes<'a, B: Lifts<(), Tally> + 'static = Straight> {
  play: &'a Play<B>,
  pub(super) caught: Vec<Caught>,
}

impl<'a, B: Lifts<(), Tally> + 'static> Finishes<'a, B> {
  pub(super) const fn new(play: &'a Play<B>) -> Self {
    Self {
      play,
      caught: Vec::new(),
    }
  }
}

impl<B: Lifts<(), Tally> + 'static> Acts<Tally> for Finishes<'_, B> {
  fn tell(&mut self, owed: Owed<u8>) {
    match owed {
      Owed::Settled {
        origin,
        at,
        counts,
        stream,
        ..
      } => {
        self.play.marks.fetch_add(1, Ordering::SeqCst);
        let stream = stream.expect("a stream's item has its stream");
        let (_, ending) = stream.told(origin, at, counts);
        if let Some(ending) = ending {
          self.play.hear(&ending);
        }
      }
      Owed::Ended(ending) => self.play.hear(&ending),
    }
  }

  fn help(&mut self, handed: usize) {
    let play = self.play;
    work_off(self, &play.lends, &crate::team::Tally::new(), handed);
  }

  fn spend(&mut self, spent: Spent) {
    spent.let_go(&mut self.caught);
  }

  fn caught(&mut self) -> &mut Vec<Caught> {
    &mut self.caught
  }
}

#[test]
fn r36_a_take_against_the_close_of_its_stream() {
  model_with_branches(BRANCHES, || {
    let play = StdArc::new(Play::new(2));
    let (stream, first) = play.reserve(Some(A));
    let (_, second) = play.reserve(None);
    assert!(play.send(&stream, first, 0) && play.send(&stream, second, 1));
    let (_, ticket) = play.look();

    let member = {
      let (play, stream) = (StdArc::clone(&play), StdArc::clone(&stream));
      thread::spawn(move || play.work(&stream, ticket))
    };
    let driver = {
      let (play, stream) = (StdArc::clone(&play), StdArc::clone(&stream));
      thread::spawn(move || play.give_up(&stream))
    };

    member.join().unwrap();
    driver.join().unwrap();
    play.ends_well();
  });
}

#[test]
fn r36_a_send_against_the_close_of_its_stream() {
  model_with_branches(BRANCHES, || {
    let play = StdArc::new(Play::new(1));
    let (stream, permit) = play.reserve(Some(A));

    let producer = {
      let (play, stream) = (StdArc::clone(&play), StdArc::clone(&stream));
      thread::spawn(move || {
        play.send(&stream, permit, 0);
      })
    };
    let driver = {
      let (play, stream) = (StdArc::clone(&play), StdArc::clone(&stream));
      thread::spawn(move || play.give_up(&stream))
    };

    producer.join().unwrap();
    driver.join().unwrap();
    play.ends_well();
  });
}

#[test]
fn r38_a_send_against_a_graceful_stop() {
  model_with_branches(BRANCHES, || {
    let play = StdArc::new(Play::new(1));
    let (stream, permit) = play.reserve(None);
    let (record, _input) = Record::new();
    let way = Way::new(StdArc::clone(&play.table), record);

    let producer = {
      let (play, stream) = (StdArc::clone(&play), StdArc::clone(&stream));
      thread::spawn(move || play.send(&stream, permit, 0))
    };
    let driver = {
      let play = StdArc::clone(&play);
      thread::spawn(move || {
        let mut acts = Finishes::new(&play);
        way.close(&mut Vec::new(), &mut acts);
        assert!(acts.caught.is_empty());
      })
    };

    let sent = producer.join().unwrap();
    driver.join().unwrap();
    assert_eq!(
      play.endings.load(Ordering::SeqCst),
      0,
      "an open stream has no fate"
    );
    if sent {
      // The item is there to be worked, and keeps the team until it is.
      assert!(!play.table.lists.has_ended());
      assert_eq!(stream.queued(), 1);
      let unassigned = play.table.lists.unassigned();
      assert_eq!(unassigned.len(), 1);
      assert_eq!(stream.listing(), Some((unassigned[0], None)));
    } else {
      assert!(play.table.lists.has_ended());
    }
  });
}

/// A clone of the node below, which logs each `settled` and each `ended`. The log's lock is std's,
/// held for one push: no part of what loom explores.
#[derive(Clone, Default)]
pub(super) struct Logs(StdArc<StdMutex<Vec<&'static str>>>);

impl Logs {
  fn push(&self, entry: &'static str) {
    self.0.lock().unwrap().push(entry);
  }
}

impl Downstream<u8, ()> for Logs {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, u8>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, u8>, (): ()) -> Result<(), DownstreamClosed<()>> {
    Ok(())
  }

  fn settled(&mut self, _: Parent<'_, u8>, _: Fate) {
    self.push("settled");
  }

  fn ended(&mut self, _: Parent<'_, u8>, _: Fate) {
    self.push("ended");
  }
}

/// The stream's second item is in A's hands, inside an act of A's on its clone, as A is reclaimed:
/// its mark waits for that act, and the stream's end for that mark, whoever tells the two.
#[test]
fn r34_a_withheld_mark_and_the_end_of_its_stream() {
  model_with_branches(BRANCHES, || {
    let log = Logs(StdArc::new(StdMutex::new(Vec::new())));
    let flusher = Arc::new(Flusher::new());
    let generation = flusher.advance(&mut Vec::new()).unwrap();
    assert!(flusher.cell().fill(log.clone()).is_ok());
    let play = StdArc::new(Play::waking(2, flusher.waker().clone()));
    let (record, _input) = Record::new();
    let way = Way::new(StdArc::clone(&play.table), Arc::clone(&record));
    let reach = Arc::new(Reach::<(), Tally, Logs>::new(
      A,
      MemberWaker::task(),
      Arc::new(()),
    ));
    let filled = reach.downstream().fill(log.clone(), &mut Vec::new());
    assert!(filled.is_ok());

    // The first item is worked, and its mark told, before the log begins.
    let (stream, first) = play.reserve(Some(A));
    let (_, second) = play.reserve(None);
    assert!(play.send(&stream, first, 0) && play.send(&stream, second, 1));
    let (_, ticket) = play.look();
    play.work(&stream, ticket);
    // The second is in A's hands, and A's clone is out for an act that names it.
    let (_, ticket) = play.look();
    let Taking::Turn(Some(claim)) = play.take(&stream, ticket) else {
      panic!("the second item is A's to work");
    };
    assert!(reach.claims().lend(&mut vec![claim]).is_none());
    let Taken::Held((clone, parked)) = reach.downstream().take(Some(at(1, false))) else {
      panic!("A's clone rests in its cell");
    };

    let member = {
      let (play, reach) = (StdArc::clone(&play), Arc::clone(&reach));
      let (flusher, log) = (Arc::clone(&flusher), log.clone());
      thread::spawn(move || {
        log.push("act");
        // A mark that the driver left for this act joins the late marks as the clone comes back.
        if let Err(Back {
          mark: Moved::Late, ..
        }) = reach.downstream().put(clone, parked, &play.late)
        {
          flusher.waker().wake_by_ref();
        }
      })
    };
    let driver = {
      let (play, reach) = (StdArc::clone(&play), Arc::clone(&reach));
      let (flusher, record) = (Arc::clone(&flusher), Arc::clone(&record));
      let mut own = log.clone();
      thread::spawn(move || {
        let (mut letting, mut caught) = (Letting::default(), Vec::new());
        let team = TeamWords {
          flusher: flusher.waker(),
          record: &record,
          lends: &play.lends,
        };
        let mut acts =
          OnDriver::<Tally, Logs, ()>::new(Some(&mut own), team, &mut letting, &mut caught);
        let reclaimed = reach.reclaim(&way, Some(lost()), &mut acts);
        assert_eq!(reclaimed.defect, None);
        assert!(caught.is_empty());
      })
    };
    let round_of = {
      let (play, flusher) = (StdArc::clone(&play), Arc::clone(&flusher));
      let record = Arc::clone(&record);
      move || {
        let (mut lists, mut caught) = (RoundLists::new(), Vec::new());
        let _ = round::<Tally, (), _>(
          &flusher,
          generation,
          &play.late,
          &play.lends,
          &record,
          &mut lists,
          &mut caught,
        );
        assert!(caught.is_empty());
      }
    };
    let flushes = thread::spawn(round_of.clone());

    member.join().unwrap();
    driver.join().unwrap();
    flushes.join().unwrap();
    // Whatever was owed after that round raised the flusher again.
    round_of();
    assert_eq!(*log.0.lock().unwrap(), ["act", "settled", "ended"]);
  });
}
