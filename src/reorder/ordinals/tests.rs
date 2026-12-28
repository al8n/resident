use std::collections::{BTreeSet, VecDeque};

use proptest::prelude::*;

use super::*;
use crate::{Generation, MemberIndex};

const M_A: Member = member(0, 0);
const M_B: Member = member(1, 0);

/// An origin that is neither `Clone` nor `PartialEq`.
#[derive(Debug)]
struct Tag(u64);

/// An output that is neither `Clone` nor `PartialEq`.
#[derive(Debug)]
struct Out(u64);

const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

fn window(size: usize) -> NonZeroUsize {
  NonZeroUsize::new(size).expect("a window is above zero")
}

#[derive(Debug, PartialEq, Eq)]
enum Seen {
  Output {
    ordinal: u64,
    origin: u64,
    tail: bool,
    value: u64,
  },
  Settled {
    ordinal: u64,
    origin: u64,
    fate: Fate,
  },
}

/// Takes one step through `leave`, marks it `Done`, and records what left.
fn step_done(ordinals: &mut Ordinals<Tag, Out>) -> Option<Seen> {
  let (leaving, step) = ordinals.leave()?;
  let ordinal = leaving.ordinal;
  let origin = leaving.origin.0;
  let tail = leaving.tail;
  let back = ordinals.returned(leaving, Returned::Done);
  match step {
    Step::Output(Out(value)) => {
      if tail {
        if let Some(Tag(returned)) = back {
          assert_eq!(returned, origin);
        }
      } else {
        assert!(back.is_none());
      }
      Some(Seen::Output {
        ordinal,
        origin,
        tail,
        value,
      })
    }
    Step::Settled(fate) => {
      assert!(!tail);
      assert_eq!(back.map(|tag| tag.0), Some(origin));
      Some(Seen::Settled {
        ordinal,
        origin,
        fate,
      })
    }
  }
}

#[test]
fn an_output_leaves_after_every_earlier_item() {
  let mut ord = Ordinals::new(window(4));
  assert!(ord.wants_origin(0, false));
  assert!(ord.hold(0, Some(M_A), Some(Tag(10))).is_none());
  assert!(!ord.wants_origin(0, false));

  assert!(ord.hold(1, Some(M_B), Some(Tag(11))).is_none());
  let (sent, unused) = ord.output(1, false, Out(100), None);
  assert!(sent.is_ok() && unused.is_none());
  let (sent, unused) = ord.output(1, false, Out(101), None);
  assert!(sent.is_ok() && unused.is_none());
  assert!(ord.settle(1, Fate::Whole, None).is_none());

  assert!(!ord.may_leave());
  assert!(ord.leave().is_none());

  assert!(ord.settle(0, Fate::Whole, None).is_none());
  assert!(ord.may_leave());
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 0,
      origin: 10,
      fate: Fate::Whole,
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Output {
      ordinal: 1,
      origin: 11,
      tail: false,
      value: 100,
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Output {
      ordinal: 1,
      origin: 11,
      tail: false,
      value: 101,
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 1,
      origin: 11,
      fate: Fate::Whole,
    })
  );
  assert!(!ord.may_leave());
  assert!(step_done(&mut ord).is_none());
}

#[test]
fn the_oldest_items_outputs_leave_before_it_is_settled() {
  let mut ord = Ordinals::new(window(2));
  assert!(ord.hold(0, Some(M_A), Some(Tag(10))).is_none());
  let (sent, unused) = ord.output(0, false, Out(42), None);
  assert!(sent.is_ok() && unused.is_none());

  assert!(ord.may_leave());
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Output {
      ordinal: 0,
      origin: 10,
      tail: false,
      value: 42,
    })
  );
  assert!(!ord.may_leave());
  assert!(step_done(&mut ord).is_none());
}

#[test]
fn an_unsent_output_goes_back_to_the_front() {
  let mut ord = Ordinals::new(window(2));
  assert!(ord.hold(0, Some(M_A), Some(Tag(10))).is_none());
  assert!(ord.output(0, false, Out(1), None).0.is_ok());
  assert!(ord.output(0, false, Out(2), None).0.is_ok());

  let (leaving, step) = ord.leave().expect("the first output leaves");
  let Step::Output(first) = step else {
    panic!("expected an output");
  };
  assert_eq!(first.0, 1);
  assert!(ord.returned(leaving, Returned::Unsent(first)).is_none());

  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Output {
      ordinal: 0,
      origin: 10,
      tail: false,
      value: 1,
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Output {
      ordinal: 0,
      origin: 10,
      tail: false,
      value: 2,
    })
  );
  assert!(step_done(&mut ord).is_none());
}

#[test]
fn the_gate_waits_on_another_members_item_alone() {
  let mut ord: Ordinals<Tag, Out> = Ordinals::new(window(2));

  // Ordinal 0 is open, with nobody holding it yet.
  assert_eq!(ord.gate(0, Some(M_B), false), Gate::Open);
  assert_eq!(ord.gate(1, Some(M_B), false), Gate::Open);
  assert_eq!(ord.gate(2, Some(M_B), false), Gate::Open);
  assert_eq!(ord.gate(2, None, false), Gate::Open);

  // Member A takes ordinal 0 in hand.
  assert!(ord.hold(0, Some(M_A), Some(Tag(10))).is_none());
  assert_eq!(ord.gate(0, Some(M_B), false), Gate::Open);
  assert_eq!(ord.gate(1, Some(M_B), false), Gate::Open);
  assert_eq!(ord.gate(2, Some(M_B), false), Gate::Wait);
  assert_eq!(ord.gate(2, None, false), Gate::Wait);
  assert_eq!(ord.gate(2, Some(M_A), false), Gate::Open);

  // `requeued` takes ordinal 0 out of member A's hands.
  assert!(ord.hold(0, None, None).is_none());
  assert_eq!(ord.gate(2, Some(M_B), false), Gate::Open);
  assert_eq!(ord.gate(2, None, false), Gate::Open);

  // Member A holds ordinal 0 again, and then settles it.
  assert!(ord.hold(0, Some(M_A), None).is_none());
  assert_eq!(ord.gate(2, Some(M_B), false), Gate::Wait);
  assert!(ord.settle(0, Fate::Whole, None).is_none());
  assert_eq!(ord.gate(2, Some(M_B), false), Gate::Open);
  assert_eq!(ord.gate(2, None, false), Gate::Open);
}

#[test]
fn the_first_end_stands_and_a_settled_item_sends_nothing_more() {
  let mut ord = Ordinals::new(window(2));
  assert!(ord.hold(0, Some(M_A), Some(Tag(10))).is_none());
  assert!(ord.hold(1, Some(M_B), Some(Tag(11))).is_none());
  assert!(ord.settle(1, Fate::Whole, None).is_none());

  assert_eq!(ord.gate(1, Some(M_B), false), Gate::Closed);
  assert_eq!(
    ord
      .settle(1, Fate::GivenUp(OutcomeKind::Blamed), Some(Tag(91)))
      .map(|tag| tag.0),
    Some(91)
  );
  assert_eq!(
    ord.hold(1, Some(M_B), Some(Tag(92))).map(|tag| tag.0),
    Some(92)
  );
  let (sent, unused) = ord.output(1, false, Out(55), Some(Tag(93)));
  assert_eq!(sent.err().map(|out| out.0), Some(55));
  assert_eq!(unused.map(|tag| tag.0), Some(93));

  assert!(ord.settle(0, Fate::Whole, None).is_none());
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 0,
      origin: 10,
      fate: Fate::Whole,
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 1,
      origin: 11,
      fate: Fate::Whole,
    })
  );
  assert!(step_done(&mut ord).is_none());

  // Once passed on (`ordinal < next`), every door still changes nothing and hands back what came.
  assert!(!ord.wants_origin(1, false));
  assert_eq!(ord.gate(1, Some(M_B), false), Gate::Closed);
  assert_eq!(
    ord
      .settle(1, Fate::GivenUp(OutcomeKind::Blamed), Some(Tag(94)))
      .map(|tag| tag.0),
    Some(94)
  );
  assert_eq!(
    ord.hold(1, Some(M_B), Some(Tag(95))).map(|tag| tag.0),
    Some(95)
  );
  let (sent, unused) = ord.output(1, false, Out(56), Some(Tag(96)));
  assert_eq!(sent.err().map(|out| out.0), Some(56));
  assert_eq!(unused.map(|tag| tag.0), Some(96));
}

#[test]
fn a_spoiled_item_is_not_whole() {
  let mut ord = Ordinals::new(window(2));

  assert!(ord.hold(0, Some(M_A), Some(Tag(10))).is_none());
  assert!(ord.output(0, false, Out(1), None).0.is_ok());
  let (leaving, step) = ord.leave().expect("output leaves");
  assert!(matches!(step, Step::Output(Out(1))));
  assert!(ord.returned(leaving, Returned::Lost).is_none());
  assert!(ord.settle(0, Fate::Whole, None).is_none());
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 0,
      origin: 10,
      fate: Fate::GivenUp(OutcomeKind::Displaced),
    })
  );

  assert!(ord.hold(1, Some(M_A), Some(Tag(11))).is_none());
  assert!(ord.output(1, false, Out(2), None).0.is_ok());
  let (leaving, step) = ord.leave().expect("output leaves");
  assert!(matches!(step, Step::Output(Out(2))));
  assert!(ord.returned(leaving, Returned::Lost).is_none());
  assert!(
    ord
      .settle(1, Fate::GivenUp(OutcomeKind::Blamed), None)
      .is_none()
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 1,
      origin: 11,
      fate: Fate::GivenUp(OutcomeKind::Blamed),
    })
  );
}

#[test]
fn a_close_lets_every_output_go_and_keeps_the_marks() {
  let mut ord = Ordinals::new(window(4));
  assert!(ord.hold(0, Some(M_A), Some(Tag(10))).is_none());
  assert!(ord.output(0, false, Out(100), None).0.is_ok());
  assert!(ord.output(0, false, Out(101), None).0.is_ok());

  assert!(ord.hold(1, Some(M_B), Some(Tag(11))).is_none());
  assert!(ord.settle(1, Fate::Whole, None).is_none());

  assert!(ord.hold(2, Some(M_A), Some(Tag(12))).is_none());
  assert!(ord.output(2, false, Out(200), None).0.is_ok());

  let mut spent = Vec::new();
  ord.close(&mut spent);
  let spent_outputs: Vec<u64> = spent
    .into_iter()
    .map(|entry| match entry {
      Spent::Output(Out(value)) => value,
      Spent::Origin(Tag(origin)) => panic!("unexpected spent origin {origin}"),
    })
    .collect();
  assert_eq!(spent_outputs, [100, 101, 200]);

  assert_eq!(ord.gate(0, Some(M_A), false), Gate::Closed);
  assert_eq!(ord.gate(0, Some(M_A), true), Gate::Closed);
  let (sent, unused) = ord.output(0, false, Out(300), Some(Tag(90)));
  assert_eq!(sent.err().map(|out| out.0), Some(300));
  assert_eq!(unused.map(|tag| tag.0), Some(90));
  let (sent, unused) = ord.output(0, true, Out(301), Some(Tag(91)));
  assert_eq!(sent.err().map(|out| out.0), Some(301));
  assert_eq!(unused.map(|tag| tag.0), Some(91));

  assert!(ord.leave().is_none());
  assert!(ord.settle(0, Fate::Whole, None).is_none());
  assert!(ord.settle(2, Fate::Whole, None).is_none());

  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 0,
      origin: 10,
      fate: Fate::GivenUp(OutcomeKind::Displaced),
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 1,
      origin: 11,
      fate: Fate::Whole,
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 2,
      origin: 12,
      fate: Fate::GivenUp(OutcomeKind::Displaced),
    })
  );
  assert!(step_done(&mut ord).is_none());
}

#[test]
fn a_tail_follows_its_parents_mark() {
  let mut ord = Ordinals::new(window(4));
  assert!(ord.hold(0, Some(M_A), Some(Tag(10))).is_none());
  assert!(ord.hold(1, Some(M_B), Some(Tag(11))).is_none());

  assert!(ord.wants_origin(1, true));
  let (sent, unused) = ord.output(1, true, Out(50), Some(Tag(21)));
  assert!(sent.is_ok() && unused.is_none());
  assert!(!ord.wants_origin(1, true));

  assert!(!ord.may_leave());
  assert!(ord.leave().is_none());

  assert!(ord.settle(0, Fate::Whole, None).is_none());
  assert!(ord.settle(1, Fate::Whole, None).is_none());

  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 0,
      origin: 10,
      fate: Fate::Whole,
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 1,
      origin: 11,
      fate: Fate::Whole,
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Output {
      ordinal: 1,
      origin: 21,
      tail: true,
      value: 50,
    })
  );
  assert!(step_done(&mut ord).is_none());

  // A tail of an ordinal that was already passed on leaves at once.
  assert!(ord.wants_origin(0, true));
  let (sent, unused) = ord.output(0, true, Out(60), Some(Tag(20)));
  assert!(sent.is_ok() && unused.is_none());
  assert!(ord.may_leave());
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Output {
      ordinal: 0,
      origin: 20,
      tail: true,
      value: 60,
    })
  );
  assert!(!ord.may_leave());
  assert!(step_done(&mut ord).is_none());
}

#[test]
fn an_item_with_no_origin_is_passed_by() {
  let mut ord = Ordinals::new(window(2));
  assert!(
    ord
      .settle(0, Fate::GivenUp(OutcomeKind::Withdrawn), None)
      .is_none()
  );
  assert!(ord.settle(1, Fate::Whole, Some(Tag(11))).is_none());

  assert!(ord.may_leave());
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Settled {
      ordinal: 1,
      origin: 11,
      fate: Fate::Whole,
    })
  );
  assert!(!ord.may_leave());
  assert!(step_done(&mut ord).is_none());
}

#[test]
fn an_unsent_output_leaves_before_a_tail_that_came_since() {
  let mut ord = Ordinals::new(window(4));
  for i in 0..5 {
    assert!(ord.settle(i, Fate::Whole, Some(Tag(i))).is_none());
    assert_eq!(
      step_done(&mut ord),
      Some(Seen::Settled {
        ordinal: i,
        origin: i,
        fate: Fate::Whole,
      })
    );
  }

  assert!(ord.hold(5, Some(M_A), Some(Tag(15))).is_none());
  assert!(ord.output(5, false, Out(500), None).0.is_ok());

  let (leaving, step) = ord.leave().expect("output at next leaves");
  let Step::Output(unsent) = step else {
    panic!("expected an output");
  };
  assert_eq!((leaving.ordinal, leaving.tail, unsent.0), (5, false, 500));
  assert!(ord.returned(leaving, Returned::Unsent(unsent)).is_none());

  assert!(ord.output(3, true, Out(300), Some(Tag(33))).0.is_ok());

  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Output {
      ordinal: 5,
      origin: 15,
      tail: false,
      value: 500,
    })
  );
  assert_eq!(
    step_done(&mut ord),
    Some(Seen::Output {
      ordinal: 3,
      origin: 33,
      tail: true,
      value: 300,
    })
  );
  assert!(step_done(&mut ord).is_none());
}

/// A hold with no origin makes no entry, but the window counts from it: until the member lets the
/// ordinal go, or an entry is made, which has the word from then on.
#[test]
fn a_hold_with_no_origin_keeps_its_holder_alone() {
  let mut ord: Ordinals<Tag, Out> = Ordinals::new(window(1));
  assert!(ord.hold(0, Some(M_A), None).is_none());
  assert!(ord.wants_origin(0, false));
  assert_eq!(ord.gate(1, Some(M_B), false), Gate::Wait);
  assert_eq!(ord.gate(1, Some(M_A), false), Gate::Open);
  let (sent, unused) = ord.output(0, false, Out(7), None);
  assert_eq!(sent.err().map(|out| out.0), Some(7));
  assert!(unused.is_none());

  assert!(ord.hold(0, None, None).is_none());
  assert_eq!(ord.gate(1, Some(M_B), false), Gate::Open);

  assert!(ord.hold(0, Some(M_A), None).is_none());
  assert!(ord.hold(0, Some(M_A), Some(Tag(10))).is_none());
  assert!(ord.held.is_empty(), "the entry says who has it");
  assert_eq!(ord.gate(1, Some(M_B), false), Gate::Wait);
  assert!(ord.settle(0, Fate::Whole, None).is_none());

  assert!(ord.hold(1, Some(M_A), None).is_none());
  assert!(ord.settle(1, Fate::Whole, None).is_none());
  assert!(ord.held.is_empty(), "a settled item is in nobody's hands");
}

#[derive(Clone, Copy)]
struct Queued {
  lane: usize,
  ordinal: u64,
  outputs: u8,
}

struct InHand {
  item: Queued,
  sent: u8,
}

struct ActiveTurn {
  fresh: bool,
  items: VecDeque<InHand>,
}

struct Worker {
  index: u32,
  generation: u64,
  turn: Option<ActiveTurn>,
}

impl Worker {
  const fn id(&self) -> Member {
    member(self.index, self.generation)
  }
}

const fn origin_tag(lane: usize, ordinal: u64) -> u64 {
  ((lane as u64) << 32) | ordinal
}

/// The items whose origin cannot be cloned in one step of the team: a bit for each ordinal, by its
/// last three bits.
#[derive(Clone, Copy)]
struct Fails(u8);

impl Fails {
  const NONE: Self = Self(0);

  const fn of(self, item: Queued) -> bool {
    self.0 >> (item.ordinal % 8) & 1 == 1
  }

  /// What a door has of `item`'s origin once it asked its lane: none, where the lane wants none, or
  /// where the clone fails.
  fn cloned(self, lanes: &[Ordinals<Tag, Out>], item: Queued) -> Option<Tag> {
    let wants = lanes[item.lane].wants_origin(item.ordinal, false);
    (wants && !self.of(item)).then_some(Tag(origin_tag(item.lane, item.ordinal)))
  }

  /// Settles `item`. One that has no entry, and whose origin cannot be cloned now, is told no mark.
  fn settle(
    self,
    lanes: &mut [Ordinals<Tag, Out>],
    untold: &mut [BTreeSet<u64>],
    item: Queued,
    fate: Fate,
  ) {
    if self.of(item) && lanes[item.lane].wants_origin(item.ordinal, false) {
      untold[item.lane].insert(item.ordinal);
    }
    let origin = self.cloned(lanes, item);
    assert!(
      lanes[item.lane]
        .settle(item.ordinal, fate, origin)
        .is_none()
    );
  }
}

fn shuffle<T>(items: &mut [T], mut seed: u64) {
  for end in (1..items.len()).rev() {
    seed = seed
      .wrapping_mul(6_364_136_223_846_793_005)
      .wrapping_add(1_442_695_040_888_963_407);
    let pick = ((seed >> 32) as usize) % (end + 1);
    items.swap(pick, end);
  }
}

fn advance_worker(
  worker: &mut Worker,
  lanes: &mut [Ordinals<Tag, Out>],
  untold: &mut [BTreeSet<u64>],
  next_out: &mut u64,
  fails: Fails,
) {
  let me = worker.id();
  let Some(turn) = &mut worker.turn else {
    return;
  };
  let Some(front) = turn.items.front_mut() else {
    worker.turn = None;
    return;
  };
  if front.sent < front.item.outputs {
    let item = front.item;
    if lanes[item.lane].wants_origin(item.ordinal, false) {
      let Some(origin) = fails.cloned(lanes, item) else {
        // The door's panic gives the item up.
        turn.items.pop_front();
        fails.settle(lanes, untold, item, Fate::GivenUp(OutcomeKind::Displaced));
        if turn.items.is_empty() {
          worker.turn = None;
        }
        return;
      };
      assert!(
        lanes[item.lane]
          .hold(item.ordinal, Some(me), Some(origin))
          .is_none()
      );
    }
    match lanes[item.lane].gate(item.ordinal, Some(me), false) {
      Gate::Open => {
        let value = *next_out;
        *next_out += 1;
        let (sent, unused) = lanes[item.lane].output(item.ordinal, false, Out(value), None);
        assert!(sent.is_ok() && unused.is_none());
        front.sent += 1;
      }
      Gate::Wait => {}
      Gate::Closed => panic!("the lane was never closed"),
    }
  } else {
    let done = turn.items.pop_front().expect("front item stands");
    fails.settle(lanes, untold, done.item, Fate::Whole);
    if turn.items.is_empty() {
      worker.turn = None;
    }
  }
}

type StepDraw = (u8, u8, u8, u64);

fn run_team(lane_counts: &[Vec<u8>], win: NonZeroUsize, width: usize, draws: &[StepDraw]) {
  let mut lanes: Vec<Ordinals<Tag, Out>> =
    (0..lane_counts.len()).map(|_| Ordinals::new(win)).collect();
  let mut fresh: Vec<VecDeque<Queued>> = lane_counts
    .iter()
    .enumerate()
    .map(|(lane, outputs)| {
      outputs
        .iter()
        .enumerate()
        .map(|(ordinal, &outputs)| Queued {
          lane,
          ordinal: ordinal as u64,
          outputs,
        })
        .collect()
    })
    .collect();
  let mut again: VecDeque<Queued> = VecDeque::new();
  let mut workers: Vec<Worker> = (0..width)
    .map(|idx| Worker {
      index: u32::try_from(idx).expect("four members at most"),
      generation: 0,
      turn: None,
    })
    .collect();
  let mut seen: Vec<Vec<Seen>> = (0..lane_counts.len()).map(|_| Vec::new()).collect();
  let mut untold: Vec<BTreeSet<u64>> = vec![BTreeSet::new(); lane_counts.len()];
  let mut next_out: u64 = 0;

  let drain_all = |lanes: &mut [Ordinals<Tag, Out>], seen: &mut [Vec<Seen>]| {
    for (lane, log) in lanes.iter_mut().zip(seen.iter_mut()) {
      while let Some(step) = step_done(lane) {
        log.push(step);
      }
    }
  };

  let is_waiting = |worker: &Worker, lanes: &[Ordinals<Tag, Out>]| -> bool {
    let Some(turn) = &worker.turn else {
      return false;
    };
    let Some(front) = turn.items.front() else {
      return false;
    };
    front.sent < front.item.outputs
      && lanes[front.item.lane].gate(front.item.ordinal, Some(worker.id()), false) == Gate::Wait
  };

  let check_progress = |workers: &[Worker],
                        lanes: &[Ordinals<Tag, Out>],
                        fresh: &[VecDeque<Queued>],
                        again: &VecDeque<Queued>| {
    let any_busy = workers.iter().any(|worker| worker.turn.is_some());
    if !any_busy {
      return;
    }
    let all_busy_waiting = workers
      .iter()
      .filter(|worker| worker.turn.is_some())
      .all(|worker| is_waiting(worker, lanes));
    let has_queued = fresh.iter().any(|queue| !queue.is_empty()) || !again.is_empty();
    let any_free_can_take = has_queued && workers.iter().any(|worker| worker.turn.is_none());
    assert!(
      !(all_busy_waiting && !any_free_can_take),
      "every busy member stands at a Wait with nobody free to move"
    );
  };

  for &(who, choice, loss, seed) in draws {
    let fails = if loss & 0x30 == 0 {
      Fails(seed.to_le_bytes()[7])
    } else {
      Fails::NONE
    };
    let idx = usize::from(who) % width;
    let me = workers[idx].id();
    if workers[idx].turn.is_none() {
      let has_fresh = fresh.iter().any(|queue| !queue.is_empty());
      let has_again = !again.is_empty();
      if !has_fresh && !has_again {
        if workers.iter().all(|worker| worker.turn.is_none()) {
          break;
        }
        continue;
      }
      let take_again = has_again && (!has_fresh || (choice & 1) == 0);
      if take_again {
        let item = again.pop_front().expect("an item waits to be asked again");
        let origin = fails.cloned(&lanes, item);
        assert!(
          lanes[item.lane]
            .hold(item.ordinal, Some(me), origin)
            .is_none()
        );
        workers[idx].turn = Some(ActiveTurn {
          fresh: false,
          items: VecDeque::from([InHand { item, sent: 0 }]),
        });
      } else {
        let cap = usize::from((choice >> 2) % 5) + 1;
        let mut batch = Vec::with_capacity(cap);
        for queue in &mut fresh {
          while batch.len() < cap {
            let Some(item) = queue.pop_front() else {
              break;
            };
            let origin = fails.cloned(&lanes, item);
            assert!(
              lanes[item.lane]
                .hold(item.ordinal, Some(me), origin)
                .is_none()
            );
            batch.push(InHand { item, sent: 0 });
          }
        }
        if (choice & 2) != 0 {
          shuffle(&mut batch, seed);
        }
        workers[idx].turn = Some(ActiveTurn {
          fresh: true,
          items: VecDeque::from(batch),
        });
      }
    } else if (loss & 15) == 0 {
      let turn = workers[idx].turn.take().expect("worker has a turn");
      for held in turn.items {
        if turn.fresh && held.sent == 0 {
          let origin = fails.cloned(&lanes, held.item);
          assert!(
            lanes[held.item.lane]
              .hold(held.item.ordinal, None, origin)
              .is_none()
          );
          again.push_back(held.item);
        } else {
          let fate = Fate::GivenUp(OutcomeKind::Displaced);
          fails.settle(&mut lanes, &mut untold, held.item, fate);
        }
      }
      workers[idx].generation += 1;
    } else {
      advance_worker(
        &mut workers[idx],
        &mut lanes,
        &mut untold,
        &mut next_out,
        fails,
      );
    }
    drain_all(&mut lanes, &mut seen);
    check_progress(&workers, &lanes, &fresh, &again);
  }

  loop {
    let mut moved = false;
    for idx in 0..width {
      let mut step_moved = false;
      let me = workers[idx].id();
      if workers[idx].turn.is_none() {
        let has_fresh = fresh.iter().any(|queue| !queue.is_empty());
        let has_again = !again.is_empty();
        if has_fresh {
          let mut batch = Vec::with_capacity(5);
          for queue in &mut fresh {
            while batch.len() < 5 {
              let Some(item) = queue.pop_front() else {
                break;
              };
              let origin = Fails::NONE.cloned(&lanes, item);
              assert!(
                lanes[item.lane]
                  .hold(item.ordinal, Some(me), origin)
                  .is_none()
              );
              batch.push(InHand { item, sent: 0 });
            }
          }
          workers[idx].turn = Some(ActiveTurn {
            fresh: true,
            items: VecDeque::from(batch),
          });
          step_moved = true;
        } else if has_again {
          let item = again.pop_front().expect("an item waits to be asked again");
          let origin = Fails::NONE.cloned(&lanes, item);
          assert!(
            lanes[item.lane]
              .hold(item.ordinal, Some(me), origin)
              .is_none()
          );
          workers[idx].turn = Some(ActiveTurn {
            fresh: false,
            items: VecDeque::from([InHand { item, sent: 0 }]),
          });
          step_moved = true;
        }
      } else if !is_waiting(&workers[idx], &lanes) {
        advance_worker(
          &mut workers[idx],
          &mut lanes,
          &mut untold,
          &mut next_out,
          Fails::NONE,
        );
        step_moved = true;
      }
      if step_moved {
        moved = true;
        drain_all(&mut lanes, &mut seen);
        check_progress(&workers, &lanes, &fresh, &again);
      }
    }
    if !moved {
      check_progress(&workers, &lanes, &fresh, &again);
      break;
    }
  }

  assert!(fresh.iter().all(VecDeque::is_empty));
  assert!(again.is_empty());
  assert!(workers.iter().all(|worker| worker.turn.is_none()));

  for (lane_idx, (lane, log)) in lanes.iter_mut().zip(seen.iter()).enumerate() {
    let told = |mut next: u64| {
      while untold[lane_idx].contains(&next) {
        next += 1;
      }
      next
    };
    let mut expected_next = told(0);
    for entry in log {
      match *entry {
        Seen::Output {
          ordinal,
          origin,
          tail,
          value: _,
        } => {
          assert!(!tail);
          assert_eq!(ordinal, expected_next);
          assert_eq!(origin, origin_tag(lane_idx, ordinal));
        }
        Seen::Settled {
          ordinal,
          origin,
          fate: _,
        } => {
          assert_eq!(ordinal, expected_next);
          assert_eq!(origin, origin_tag(lane_idx, ordinal));
          expected_next = told(expected_next + 1);
        }
      }
    }
    assert_eq!(expected_next, lane_counts[lane_idx].len() as u64);
    assert!(!lane.may_leave());
    assert!(lane.leave().is_none());
    assert!(lane.items.is_empty() && lane.tails.is_empty() && !lane.out);
    assert!(lane.held.is_empty());
    let mut spent = Vec::new();
    lane.empty(&mut spent);
    assert!(spent.is_empty());
  }
}

fn properties() -> ProptestConfig {
  ProptestConfig {
    cases: 512,
    failure_persistence: None,
    ..ProptestConfig::default()
  }
}

proptest! {
  #![proptest_config(properties())]

  /// One or two lanes over a small pooled team never stand still, and pass every settled mark and
  /// output on in each lane's order, also where the origin of an item cannot be cloned at some of
  /// its doors.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn an_ordered_team_never_stands_still(
    lanes in 1_usize..=2,
    win in 1_usize..=4,
    width in 2_usize..=4,
    first_lane in proptest::collection::vec(0_u8..=2, 0..=14),
    second_lane in proptest::collection::vec(0_u8..=2, 0..=14),
    draws in proptest::collection::vec(
      (any::<u8>(), any::<u8>(), any::<u8>(), any::<u64>()),
      16..=160,
    ),
  ) {
    let counts = if lanes == 1 {
      vec![first_lane]
    } else {
      vec![first_lane, second_lane]
    };
    run_team(&counts, window(win), width, &draws);
  }
}
