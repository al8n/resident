//! A keyed stream's queue and its words, over a real channel: no lock spans the two, so the order
//! of the acts on each side decides. A take, or a send, against the stream's close; and a send
//! against a graceful stop.

use core::{
  future::Future,
  num::NonZeroUsize,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::sync::{
  Arc,
  atomic::{AtomicUsize, Ordering},
};

use fairlane::{DefaultPolicy, OwnedPermit, Received, SendError, Single};
use loom::thread;

use super::model_with_branches;
use crate::{
  Claim, Displacement, Member, Outcome, Unanswered,
  entry::{Checked, Ending, Queue, Streamed},
  fixtures::table::{A, Stream, Team, at, checked_in, wake},
  lists::Ticket,
  pooled::Envelope,
  streams::{Action, Deferred},
  sync::lock,
};

/// The key of every model's stream.
const K: u8 = 1;

/// How many branches one execution may have: a channel takes more steps than loom's default allows.
const BRANCHES: usize = 10_000;

/// A claim that counts its settlement, filed under its item's ordinal.
struct Tally {
  origin: u8,
  settled: Arc<AtomicUsize>,
}

impl Claim for Tally {
  type Answer = ();
  type Fault = ();
  type Origin = u8;

  fn origin(&self) -> u8 {
    self.origin
  }

  fn settle(self, _: Outcome<(), ()>) {
    self.settled.fetch_add(1, Ordering::SeqCst);
  }
}

type Channel = Queue<(), Tally>;
type Permit = OwnedPermit<Envelope<(), Tally>, Single, DefaultPolicy<Single>>;

/// One model's team, and what became of its items. The counts are std's: they are no part of what
/// loom explores.
struct Play {
  team: Team<Channel>,
  /// How many items the model sends.
  items: usize,
  settled: Arc<AtomicUsize>,
  /// How many sends handed their item back.
  refused: AtomicUsize,
  /// How many marks were told, each counted before it is told.
  marks: AtomicUsize,
  /// How many times the stream's fate came; and how many of those came before the last mark.
  endings: AtomicUsize,
  early: AtomicUsize,
}

impl Play {
  fn new(items: usize) -> Self {
    Self {
      team: Team::new(),
      items,
      settled: Arc::new(AtomicUsize::new(0)),
      refused: AtomicUsize::new(0),
      marks: AtomicUsize::new(0),
      endings: AtomicUsize::new(0),
      early: AtomicUsize::new(0),
    }
  }

  /// A reserve of the key's stream, over a queue that holds the model's items, with its permit.
  /// `placed`: whose stream it is, where it opens as a member's.
  fn reserve(&self, placed: Option<Member>) -> (Stream<Channel>, Permit) {
    let depth = NonZeroUsize::new(self.items).expect("a model of at least one item");
    let stream = self.team.reserve_over(K, false, placed, || {
      Queue::new(depth).expect("a ring of a few items")
    });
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
  fn send(&self, stream: &Stream<Channel>, permit: Permit, origin: u8) -> bool {
    let claim = Tally {
      origin,
      settled: Arc::clone(&self.settled),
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

  /// Settles an item that came out of `stream`'s queue, and tells its mark. `counts`: it came to a
  /// turn.
  fn settle(
    &self,
    stream: &Stream<Channel>,
    received: Received<Envelope<(), Tally>, Single>,
    outcome: Outcome<(), ()>,
    counts: bool,
  ) {
    let place = at(received.ordinal(), false);
    let ((), claim, origin) = received.into_item().open();
    // No item of a model's ends its stream, so the table hears of none.
    assert!(stream.settles(place, outcome.kind(), counts).is_none());
    claim.settle(outcome, &mut Vec::new());
    self.marks.fetch_add(1, Ordering::SeqCst);
    let (_, ending) = stream.told(origin, place, counts);
    self.hear(ending);
  }

  /// The stream's fate, where it came.
  fn hear(&self, ending: Option<Ending<u8>>) {
    if ending.is_some() {
      self.endings.fetch_add(1, Ordering::SeqCst);
      if self.marks.load(Ordering::SeqCst) != self.items {
        self.early.fetch_add(1, Ordering::SeqCst);
      }
    }
  }

  /// A's step: it takes what it picked under `ticket`, works it, and checks in.
  fn work(&self, stream: &Stream<Channel>, ticket: Ticket) {
    let (checked, wakes) = stream.check_out(A, ticket);
    wake(wakes);
    if matches!(checked, Checked::Work(_)) {
      let mut popped = Vec::new();
      stream.queue().pop(&mut popped, &mut Vec::new());
      for received in popped {
        self.settle(stream, received, Outcome::Answered(()), true);
      }
      let (_, _, ending) = checked_in(stream.check_in(A, None, false));
      self.hear(ending);
    }
  }

  /// `stream` is given up, and its close runs whole.
  fn give_up(&self, stream: &Stream<Channel>) {
    let Deferred { actions, removed } =
      lock(&self.team.streams).interrupt(stream.id(), Displacement::Withdrawn, None);
    assert_eq!(removed.queues(), 0);
    for action in actions {
      let Action::Close {
        queue: stream,
        outcome,
        state,
      } = action
      else {
        panic!("an interruption closes its stream, and nothing else");
      };
      let (rests, mut wakes) = stream.close_with(outcome, state);
      assert!(rests.is_none());
      let (mut drained, mut caught) = (Vec::new(), Vec::new());
      stream.queue().close(&mut caught);
      let total = stream.queue().total();
      stream.queue().drain(&mut drained, &mut caught);
      assert!(caught.is_empty());
      let (ending, woken) = stream.counted_in(total);
      wakes.join(woken);
      for received in drained {
        let outcome = Outcome::Unanswered(Unanswered::Displaced(Displacement::Withdrawn));
        self.settle(&stream, received, outcome, false);
      }
      self.hear(ending);
      wakes.join(stream.swept());
      wake(wakes);
    }
  }

  /// Every item was settled once, or handed back to its sender; and the stream's fate came once,
  /// after every mark, where any item was settled.
  fn ends_well(&self) {
    let settled = self.settled.load(Ordering::SeqCst);
    assert_eq!(settled + self.refused.load(Ordering::SeqCst), self.items);
    assert_eq!(
      self.endings.load(Ordering::SeqCst),
      usize::from(settled > 0)
    );
    assert_eq!(self.early.load(Ordering::SeqCst), 0);
  }
}

#[test]
fn r36_a_take_against_the_close_of_its_stream() {
  model_with_branches(BRANCHES, || {
    let play = Arc::new(Play::new(2));
    let (stream, first) = play.reserve(Some(A));
    let (_, second) = play.reserve(None);
    assert!(play.send(&stream, first, 0) && play.send(&stream, second, 1));
    let (_, ticket, own) = play.team.look(A).expect("A's stream is listed with it");
    assert!(own);

    let member = {
      let (play, stream) = (Arc::clone(&play), Arc::clone(&stream));
      thread::spawn(move || play.work(&stream, ticket))
    };
    let driver = {
      let (play, stream) = (Arc::clone(&play), Arc::clone(&stream));
      thread::spawn(move || play.give_up(&stream))
    };

    member.join().unwrap();
    driver.join().unwrap();
    play.ends_well();
    play.team.finish();
  });
}

#[test]
fn r36_a_send_against_the_close_of_its_stream() {
  model_with_branches(BRANCHES, || {
    let play = Arc::new(Play::new(1));
    let (stream, permit) = play.reserve(Some(A));

    let producer = {
      let (play, stream) = (Arc::clone(&play), Arc::clone(&stream));
      thread::spawn(move || {
        play.send(&stream, permit, 0);
      })
    };
    let driver = {
      let (play, stream) = (Arc::clone(&play), Arc::clone(&stream));
      thread::spawn(move || play.give_up(&stream))
    };

    producer.join().unwrap();
    driver.join().unwrap();
    play.ends_well();
    play.team.finish();
  });
}

#[test]
fn r38_a_send_against_a_graceful_stop() {
  model_with_branches(BRANCHES, || {
    let play = Arc::new(Play::new(1));
    let (stream, permit) = play.reserve(None);

    let producer = {
      let (play, stream) = (Arc::clone(&play), Arc::clone(&stream));
      thread::spawn(move || play.send(&stream, permit, 0))
    };
    let driver = {
      let (play, stream) = (Arc::clone(&play), Arc::clone(&stream));
      thread::spawn(move || {
        stream.queue().close(&mut Vec::new());
        let (ending, wakes) = stream.counted_in(stream.queue().total());
        assert!(ending.is_none(), "an open stream has no fate");
        wake(wakes);
        wake(play.team.lists.closing());
      })
    };

    let sent = producer.join().unwrap();
    driver.join().unwrap();
    if sent {
      // The item is there to be worked, and keeps the team until it is.
      assert!(!play.team.lists.has_ended());
      assert_eq!(stream.queued(), 1);
      let unassigned = play.team.lists.unassigned();
      assert_eq!(unassigned.len(), 1);
      assert_eq!(stream.listing(), Some((unassigned[0], None)));
    } else {
      assert!(play.team.lists.has_ended());
    }
    play.team.finish();
  });
}
