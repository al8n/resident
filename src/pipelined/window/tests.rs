use proptest::{collection::vec, prelude::*};

use super::*;
use crate::{Generation, MemberIndex, Stopping};

const M0: Member = member(0, 0);
const M1: Member = member(1, 0);
const M2: Member = member(2, 0);

const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

fn capacity(cells: usize) -> NonZeroUsize {
  NonZeroUsize::new(cells).expect("a window holds at least one cell")
}

fn stopped() -> Unanswered<Infallible> {
  Unanswered::Stopped(Stopping::Graceful)
}

/// What rests in a cell, or waits there, in a directed law: the item's ordinal.
#[derive(Debug, PartialEq, Eq)]
struct Rest(u64);

/// What `input` calls for, appended to a list of its own.
fn handle(window: &mut Window<Rest, Rest>, input: Input<Rest, Rest>) -> Vec<Action<Rest, Rest>> {
  let mut actions = Vec::new();
  window.handle(input, &mut actions);
  actions
}

#[test]
fn w0_a_promoted_stream_is_listed_for_what_was_offered() {
  let mut window = Window::new(capacity(2), false);
  assert_eq!(handle(&mut window, Input::Offered), []);
  assert!(!window.is_listed());
  assert_eq!(handle(&mut window, Input::Promoted), [Action::List]);
  assert!(window.is_listed());
}

#[test]
fn w1_an_offer_lists_an_open_stream_once() {
  let mut window = Window::new(capacity(2), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Offered), []);
}

#[test]
fn w2_a_claim_takes_the_next_item() {
  let mut window = Window::new(capacity(2), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
}

#[test]
fn w2_a_cell_that_waits_is_claimed_before_the_next_item() {
  let mut window = Window::new(capacity(3), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 }), Action::List]
  );
  assert_eq!(handle(&mut window, Input::Claimed(M1)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M1,
        ordinal: 1,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 1 }), Action::List]
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Unprepared {
        by: M1,
        ordinal: 1,
        rest: Rest(1),
      },
    ),
    []
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Unprepared {
        by: M0,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    []
  );
  assert_eq!(
    handle(&mut window, Input::Claimed(M2)),
    [
      Action::Lend(Lent::Again {
        ordinal: 0,
        rest: Rest(0),
      }),
      Action::List,
    ]
  );
}

#[test]
fn w3_a_taken_item_is_lent_and_the_stream_is_listed_for_the_next() {
  let mut window = Window::new(capacity(2), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 }), Action::List]
  );

  let mut full = Window::new(capacity(1), true);
  assert_eq!(handle(&mut full, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut full, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut full,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 })]
  );

  let mut ended = Window::new(capacity(2), true);
  assert_eq!(handle(&mut ended, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut ended, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut ended,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: true,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 })]
  );
}

#[test]
fn w4_a_dry_take_waits_for_the_next_offer() {
  let mut window = Window::new(capacity(2), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(handle(&mut window, Input::Dry(M0)), []);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
}

#[test]
fn w4_an_offer_during_a_take_that_ends_dry_is_not_lost() {
  let mut window = Window::new(capacity(2), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(handle(&mut window, Input::Offered), []);
  assert_eq!(handle(&mut window, Input::Dry(M0)), [Action::List]);
}

#[test]
fn w5_a_prepared_front_is_ready_and_no_other_cell_is() {
  let mut window = Window::new(capacity(2), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 }), Action::List]
  );
  assert_eq!(handle(&mut window, Input::Claimed(M1)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M1,
        ordinal: 1,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 1 })]
  );
  assert!(!window.is_ready());
  assert_eq!(
    handle(
      &mut window,
      Input::Prepared {
        by: M1,
        ordinal: 1,
        rest: Rest(1),
      },
    ),
    []
  );
  assert!(!window.is_ready());
  assert_eq!(
    handle(
      &mut window,
      Input::Prepared {
        by: M0,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    [Action::Ready]
  );
  assert!(window.is_ready());
}

#[test]
fn w6_an_item_prepared_once_waits_and_is_listed() {
  let mut window = Window::new(capacity(1), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 })]
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Unprepared {
        by: M0,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    [Action::List]
  );
}

#[test]
fn w7_the_front_is_lent_to_its_owner() {
  let mut window = Window::new(capacity(1), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 })]
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Prepared {
        by: M0,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    [Action::Ready]
  );
  assert_eq!(window.prepared(), 1);
  assert_eq!(
    handle(&mut window, Input::Advancing(M1)),
    [Action::Lend(Lent::Front {
      ordinal: 0,
      rest: Rest(0),
    })]
  );
  assert_eq!(window.prepared(), 0);
  assert!(window.holds());
}

#[test]
fn w8_an_advanced_front_leaves_and_the_next_one_is_ready() {
  let mut window = Window::new(capacity(2), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 }), Action::List]
  );
  assert_eq!(handle(&mut window, Input::Claimed(M1)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M1,
        ordinal: 1,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 1 })]
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Prepared {
        by: M0,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    [Action::Ready]
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Prepared {
        by: M1,
        ordinal: 1,
        rest: Rest(1),
      },
    ),
    []
  );
  assert_eq!(
    handle(&mut window, Input::Advancing(M0)),
    [Action::Lend(Lent::Front {
      ordinal: 0,
      rest: Rest(0),
    })]
  );
  assert_eq!(handle(&mut window, Input::Offered), []);
  assert_eq!(
    handle(&mut window, Input::Advanced),
    [Action::Ready, Action::List]
  );
}

#[test]
fn w9_an_interruption_discards_every_cell_but_the_one_being_advanced() {
  let mut window = Window::new(capacity(4), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 }), Action::List]
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Prepared {
        by: M0,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    [Action::Ready]
  );
  assert_eq!(
    handle(&mut window, Input::Advancing(M0)),
    [Action::Lend(Lent::Front {
      ordinal: 0,
      rest: Rest(0),
    })]
  );
  assert_eq!(handle(&mut window, Input::Claimed(M1)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M1,
        ordinal: 1,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 1 }), Action::List]
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Prepared {
        by: M1,
        ordinal: 1,
        rest: Rest(1),
      },
    ),
    []
  );
  assert_eq!(handle(&mut window, Input::Claimed(M1)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M1,
        ordinal: 2,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 2 }), Action::List]
  );
  assert_eq!(handle(&mut window, Input::Claimed(M2)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M2,
        ordinal: 3,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 3 })]
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Unprepared {
        by: M1,
        ordinal: 2,
        rest: Rest(2),
      },
    ),
    [Action::List]
  );

  let why = stopped();
  assert_eq!(
    handle(&mut window, Input::Interrupted(why.clone())),
    [
      Action::Discard(Discarded::Prepared(Rest(1))),
      Action::Discard(Discarded::Waiting(Rest(2))),
      Action::Discard(Discarded::Preparing { by: M2, ordinal: 3 }),
    ]
  );
  assert_eq!(window.cause(), Some(&why));
  assert!(!window.holds());
}

#[test]
fn w10_an_interrupted_window_answers_late_inputs_by_name() {
  let mut window = Window::new(capacity(3), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M1)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M1,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 }), Action::List]
  );
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);

  let first = stopped();
  assert_eq!(
    handle(&mut window, Input::Interrupted(first.clone())),
    [Action::Discard(Discarded::Preparing { by: M1, ordinal: 0 })]
  );

  assert_eq!(handle(&mut window, Input::Promoted), []);
  assert_eq!(handle(&mut window, Input::Offered), []);
  assert_eq!(handle(&mut window, Input::Claimed(M2)), []);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M0,
        ordinal: 1,
        last: false,
      },
    ),
    [Action::Discard(Discarded::Preparing { by: M0, ordinal: 1 })]
  );
  assert_eq!(handle(&mut window, Input::Dry(M0)), []);
  assert_eq!(
    handle(
      &mut window,
      Input::Prepared {
        by: M1,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    [Action::Discard(Discarded::Prepared(Rest(0)))]
  );
  assert_eq!(
    handle(
      &mut window,
      Input::Unprepared {
        by: M0,
        ordinal: 1,
        rest: Rest(1),
      },
    ),
    [Action::Discard(Discarded::Waiting(Rest(1)))]
  );
  assert_eq!(handle(&mut window, Input::Advancing(M2)), []);
  assert_eq!(handle(&mut window, Input::Advanced), []);
  assert_eq!(
    handle(
      &mut window,
      Input::Interrupted(Unanswered::Stopped(Stopping::Aborting)),
    ),
    []
  );
  assert_eq!(window.cause(), Some(&first));
}

#[test]
#[cfg(not(debug_assertions))]
fn an_input_out_of_order_hands_its_value_back() {
  let mut window = Window::new(capacity(2), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  let before = format!("{window:?}");
  assert_eq!(
    handle(
      &mut window,
      Input::Prepared {
        by: M0,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    [Action::Discard(Discarded::Prepared(Rest(0)))]
  );
  assert_eq!(format!("{window:?}"), before);
  assert_eq!(
    handle(
      &mut window,
      Input::Unprepared {
        by: M0,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    [Action::Discard(Discarded::Waiting(Rest(0)))]
  );
  assert_eq!(format!("{window:?}"), before);
}

#[test]
fn p21_a_front_that_was_lost_during_a_dry_take_is_listed() {
  let mut window = Window::new(capacity(2), true);
  assert_eq!(handle(&mut window, Input::Offered), [Action::List]);
  assert_eq!(handle(&mut window, Input::Claimed(M0)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Taken {
        by: M0,
        ordinal: 0,
        last: false,
      },
    ),
    [Action::Lend(Lent::Taken { ordinal: 0 }), Action::List]
  );
  assert_eq!(handle(&mut window, Input::Claimed(M1)), [Action::Take]);
  assert_eq!(
    handle(
      &mut window,
      Input::Unprepared {
        by: M0,
        ordinal: 0,
        rest: Rest(0),
      },
    ),
    []
  );
  assert_eq!(handle(&mut window, Input::Dry(M1)), [Action::List]);
  assert_eq!(
    handle(&mut window, Input::Claimed(M1)),
    [Action::Lend(Lent::Again {
      ordinal: 0,
      rest: Rest(0),
    })]
  );
}

const MEMBERS: [Member; 3] = [M0, M1, M2];

/// What rests in a cell, or waits there, under a random schedule: a unique id, the item's
/// ordinal, and whether the member still held the item's claim when its `prepare` returned.
#[derive(Debug, PartialEq, Eq)]
struct Value {
  id: usize,
  ordinal: u64,
  has_claim: bool,
}

/// What one member holds in the random schedule's driver.
#[derive(Debug, Clone, Copy)]
enum Hand {
  Free,
  ToPop,
  Popped {
    ordinal: u64,
    has_claim: bool,
  },
  Empty,
  Telling {
    ordinal: u64,
    has_claim: bool,
  },
  Preparing {
    ordinal: u64,
    second: bool,
    has_claim: bool,
  },
  Advancing {
    ordinal: u64,
    has_claim: bool,
  },
}

/// Where an item stands in the driver's own count of the window's cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CellState {
  Preparing,
  Waiting,
  Prepared,
  Advancing,
}

/// One step that the random schedule's driver may take.
#[derive(Debug, Clone, Copy)]
enum Step {
  Promote,
  Commit,
  Offer,
  Claim,
  Pop(usize),
  Tell(usize),
  Return { member: usize, unprepared: bool },
  Advance,
  EndAdvance(usize),
  Interrupt,
}

struct Drive {
  window: Window<Value, Value>,
  capacity: usize,
  items: u64,
  open: bool,
  interrupted: bool,
  listed: bool,
  ready: bool,
  committed: u64,
  offered: u64,
  queue: VecDeque<u64>,
  members: [Hand; 3],
  live_cells: VecDeque<(u64, CellState)>,
  popped: Vec<u64>,
  settled: Vec<usize>,
  value_returns: Vec<usize>,
  next_front: u64,
  advanced: u64,
}

impl Drive {
  fn new(cells: usize, open: bool, items: u64) -> Self {
    Self {
      window: Window::new(capacity(cells), open),
      capacity: cells,
      items,
      open,
      interrupted: false,
      listed: false,
      ready: false,
      committed: 0,
      offered: 0,
      queue: VecDeque::new(),
      members: [Hand::Free; 3],
      live_cells: VecDeque::new(),
      popped: Vec::new(),
      settled: vec![0; (items + 1) as usize],
      value_returns: Vec::new(),
      next_front: 0,
      advanced: 0,
    }
  }

  fn settle(&mut self, ordinal: u64) {
    let slot = &mut self.settled[ordinal as usize];
    assert_eq!(*slot, 0, "an item's claim was settled twice");
    *slot += 1;
  }

  fn note_returned(&mut self, value: &Value) {
    let slot = &mut self.value_returns[value.id];
    assert_eq!(*slot, 0, "a value came out of the window twice");
    *slot += 1;
  }

  fn free_member(&self) -> Option<usize> {
    self
      .members
      .iter()
      .position(|hand| matches!(hand, Hand::Free))
  }

  fn has_advancing(&self) -> bool {
    self
      .members
      .iter()
      .any(|hand| matches!(hand, Hand::Advancing { .. }))
  }

  fn available_steps(&self, draw: u16) -> Vec<Step> {
    let mut steps = Vec::new();
    if !self.open {
      steps.push(Step::Promote);
    }
    if !self.interrupted && self.committed <= self.items {
      steps.push(Step::Commit);
    }
    if !self.interrupted && self.offered < self.committed {
      steps.push(Step::Offer);
    }
    if self.listed && self.free_member().is_some() {
      steps.push(Step::Claim);
    }
    for (idx, hand) in self.members.iter().enumerate() {
      if matches!(hand, Hand::ToPop) {
        steps.push(Step::Pop(idx));
      }
    }
    for (idx, hand) in self.members.iter().enumerate() {
      if matches!(hand, Hand::Popped { .. } | Hand::Empty) {
        steps.push(Step::Tell(idx));
      }
    }
    for (idx, hand) in self.members.iter().enumerate() {
      if let Hand::Preparing { second, .. } = hand {
        steps.push(Step::Return {
          member: idx,
          unprepared: !*second && !draw.is_multiple_of(2),
        });
      }
    }
    if self.ready && !self.has_advancing() && self.free_member().is_some() {
      steps.push(Step::Advance);
    }
    for (idx, hand) in self.members.iter().enumerate() {
      if matches!(hand, Hand::Advancing { .. }) {
        steps.push(Step::EndAdvance(idx));
      }
    }
    steps
  }

  fn next_drain_step(&self) -> Option<Step> {
    if !self.open {
      return Some(Step::Promote);
    }
    if !self.interrupted && self.committed <= self.items {
      return Some(Step::Commit);
    }
    if !self.interrupted && self.offered < self.committed {
      return Some(Step::Offer);
    }
    if let Some(idx) = self
      .members
      .iter()
      .position(|hand| matches!(hand, Hand::Popped { .. } | Hand::Empty))
    {
      return Some(Step::Tell(idx));
    }
    if let Some(idx) = self
      .members
      .iter()
      .position(|hand| matches!(hand, Hand::ToPop))
    {
      return Some(Step::Pop(idx));
    }
    if let Some(idx) = self
      .members
      .iter()
      .position(|hand| matches!(hand, Hand::Preparing { .. }))
    {
      return Some(Step::Return {
        member: idx,
        unprepared: false,
      });
    }
    if let Some(idx) = self
      .members
      .iter()
      .position(|hand| matches!(hand, Hand::Advancing { .. }))
    {
      return Some(Step::EndAdvance(idx));
    }
    if self.ready && !self.has_advancing() && self.free_member().is_some() {
      return Some(Step::Advance);
    }
    if self.listed && self.free_member().is_some() {
      return Some(Step::Claim);
    }
    None
  }

  fn feed(&mut self, actor: Option<usize>, input: Input<Value, Value>) {
    let mut actions = Vec::new();
    self.window.handle(input, &mut actions);
    for action in actions {
      match action {
        Action::List => {
          assert!(!self.listed, "listed a stream that was already listed");
          self.listed = true;
        }
        Action::Take => {
          let idx = actor.expect("a take names a member");
          assert!(matches!(self.members[idx], Hand::Free));
          self.members[idx] = Hand::ToPop;
        }
        Action::Lend(Lent::Taken { ordinal }) => {
          let idx = actor.expect("a taken lend names a member");
          let Hand::Telling {
            ordinal: expected,
            has_claim,
          } = self.members[idx]
          else {
            panic!("lent a taken item to a member that did not tell one");
          };
          assert_eq!(ordinal, expected);
          self.members[idx] = Hand::Preparing {
            ordinal,
            second: false,
            has_claim,
          };
          self.live_cells.push_back((ordinal, CellState::Preparing));
        }
        Action::Lend(Lent::Again { ordinal, rest }) => {
          self.note_returned(&rest);
          assert_eq!(rest.ordinal, ordinal);
          assert!(rest.has_claim);
          let idx = actor.expect("a second prepare names a member");
          assert!(matches!(self.members[idx], Hand::Free));
          self.members[idx] = Hand::Preparing {
            ordinal,
            second: true,
            has_claim: rest.has_claim,
          };
          let (_, state) = self
            .live_cells
            .iter_mut()
            .find(|(held, _)| *held == ordinal)
            .expect("a waiting item stands in a cell");
          assert_eq!(*state, CellState::Waiting);
          *state = CellState::Preparing;
        }
        Action::Lend(Lent::Front { ordinal, rest }) => {
          self.note_returned(&rest);
          assert!(!self.interrupted, "a front was lent after an interruption");
          assert_eq!(ordinal, self.next_front, "fronts must be lent in order");
          self.next_front += 1;
          assert_eq!(rest.ordinal, ordinal);
          assert!(rest.has_claim);
          self.ready = false;
          let idx = actor.expect("an advance names a member");
          assert!(matches!(self.members[idx], Hand::Free));
          self.members[idx] = Hand::Advancing {
            ordinal,
            has_claim: rest.has_claim,
          };
          let front = self
            .live_cells
            .front_mut()
            .expect("an advancing front stands in a cell");
          assert_eq!(*front, (ordinal, CellState::Prepared));
          front.1 = CellState::Advancing;
        }
        Action::Ready => {
          self.ready = true;
        }
        Action::Discard(Discarded::Waiting(rest) | Discarded::Prepared(rest)) => {
          self.note_returned(&rest);
          if rest.has_claim {
            self.settle(rest.ordinal);
          }
        }
        Action::Discard(Discarded::Preparing { by, ordinal }) => {
          let idx = MEMBERS
            .iter()
            .position(|&member| member == by)
            .expect("a discarded preparation names a known member");
          match &mut self.members[idx] {
            Hand::Preparing {
              ordinal: held,
              has_claim,
              ..
            }
            | Hand::Telling {
              ordinal: held,
              has_claim,
            } => {
              assert_eq!(*held, ordinal);
              assert!(*has_claim, "claim was already taken from the member");
              *has_claim = false;
              self.settle(ordinal);
            }
            _ => panic!("discarded a preparation for a member that held none"),
          }
        }
      }
    }
  }

  fn run_step(&mut self, step: Step) {
    match step {
      Step::Promote => {
        self.open = true;
        self.feed(None, Input::Promoted);
      }
      Step::Commit => {
        let ordinal = self.committed;
        self.committed += 1;
        self.queue.push_back(ordinal);
      }
      Step::Offer => {
        self.offered += 1;
        self.feed(None, Input::Offered);
      }
      Step::Claim => {
        let idx = self.free_member().expect("a claim needs a free member");
        self.listed = false;
        self.feed(Some(idx), Input::Claimed(MEMBERS[idx]));
      }
      Step::Pop(idx) => {
        assert!(matches!(self.members[idx], Hand::ToPop));
        match self.queue.pop_front() {
          Some(ordinal) => {
            assert!(ordinal < self.items, "popped the item after the last");
            self.popped.push(ordinal);
            self.members[idx] = Hand::Popped {
              ordinal,
              has_claim: true,
            };
          }
          None => {
            self.members[idx] = Hand::Empty;
          }
        }
      }
      Step::Tell(idx) => match self.members[idx] {
        Hand::Popped { ordinal, has_claim } => {
          self.members[idx] = Hand::Telling { ordinal, has_claim };
          let last = ordinal == self.items - 1;
          self.feed(
            Some(idx),
            Input::Taken {
              by: MEMBERS[idx],
              ordinal,
              last,
            },
          );
          if matches!(self.members[idx], Hand::Telling { .. }) {
            self.members[idx] = Hand::Free;
          }
        }
        Hand::Empty => {
          self.members[idx] = Hand::Free;
          self.feed(Some(idx), Input::Dry(MEMBERS[idx]));
        }
        _ => panic!("only a member that popped tells its take"),
      },
      Step::Return { member, unprepared } => {
        let Hand::Preparing {
          ordinal, has_claim, ..
        } = self.members[member]
        else {
          panic!("only a preparing member returns from prepare");
        };
        self.members[member] = Hand::Free;
        let id = self.value_returns.len();
        self.value_returns.push(0);
        let rest = Value {
          id,
          ordinal,
          has_claim,
        };
        if !self.interrupted {
          let (_, state) = self
            .live_cells
            .iter_mut()
            .find(|(held, _)| *held == ordinal)
            .expect("a preparing item stands in a cell");
          assert_eq!(*state, CellState::Preparing);
          *state = if unprepared {
            CellState::Waiting
          } else {
            CellState::Prepared
          };
        }
        let input = if unprepared {
          Input::Unprepared {
            by: MEMBERS[member],
            ordinal,
            rest,
          }
        } else {
          Input::Prepared {
            by: MEMBERS[member],
            ordinal,
            rest,
          }
        };
        self.feed(Some(member), input);
      }
      Step::Advance => {
        let idx = self.free_member().expect("an advance needs a free member");
        self.feed(Some(idx), Input::Advancing(MEMBERS[idx]));
      }
      Step::EndAdvance(idx) => {
        let Hand::Advancing { ordinal, has_claim } = self.members[idx] else {
          panic!("only an advancing member ends an advance");
        };
        self.members[idx] = Hand::Free;
        assert!(has_claim);
        self.settle(ordinal);
        self.advanced += 1;
        if !self.interrupted {
          let removed = self.live_cells.pop_front();
          assert_eq!(removed, Some((ordinal, CellState::Advancing)));
        }
        self.feed(Some(idx), Input::Advanced);
      }
      Step::Interrupt => {
        let in_cells_not_advancing: Vec<u64> = self
          .live_cells
          .iter()
          .filter(|(_, state)| *state != CellState::Advancing)
          .map(|&(ordinal, _)| ordinal)
          .collect();
        let advancing_now = self
          .live_cells
          .iter()
          .find(|(_, state)| *state == CellState::Advancing)
          .map(|&(ordinal, _)| ordinal);
        while let Some(ordinal) = self.queue.pop_front() {
          self.settle(ordinal);
        }
        self.live_cells.clear();
        self.listed = false;
        self.ready = false;
        self.interrupted = true;
        self.feed(None, Input::Interrupted(stopped()));
        for ordinal in in_cells_not_advancing {
          assert_eq!(
            self.settled[ordinal as usize], 1,
            "an interrupted cell left its item unsettled"
          );
        }
        if let Some(ordinal) = advancing_now {
          assert_eq!(
            self.settled[ordinal as usize], 0,
            "an interruption settled the front being advanced"
          );
        }
      }
    }
  }

  fn check_step(&self) {
    assert!(
      self.window.cells.len() <= self.capacity,
      "the window holds more cells than its capacity"
    );
    assert_eq!(self.window.cells.len(), self.live_cells.len());
    assert_eq!(self.window.is_listed(), self.listed);
    if self.interrupted {
      assert_eq!(self.window.prepared(), 0);
      assert!(!self.window.holds());
    } else {
      let take_in_flight = self
        .members
        .iter()
        .any(|hand| matches!(hand, Hand::ToPop | Hand::Popped { .. } | Hand::Empty));
      let cell_waits = self
        .live_cells
        .iter()
        .any(|(_, state)| *state == CellState::Waiting);
      let room = self.live_cells.len() < self.capacity;
      let last_popped = self.popped.contains(&(self.items - 1));
      let offered_in_queue = self.queue.iter().any(|&ordinal| ordinal < self.offered);
      assert!(
        !(self.open
          && !self.listed
          && !take_in_flight
          && (cell_waits || (room && !last_popped && offered_in_queue))),
        "the stream needed a member and was not listed"
      );
      let front_prepared = matches!(self.live_cells.front(), Some((_, CellState::Prepared)));
      assert!(
        !(front_prepared && !self.ready),
        "a prepared front was not announced ready"
      );
      let prepared = self
        .live_cells
        .iter()
        .filter(|(_, state)| *state == CellState::Prepared)
        .count();
      let holds = !self.live_cells.is_empty() || take_in_flight;
      assert_eq!(self.window.prepared(), prepared);
      assert_eq!(self.window.holds(), holds);
      assert_eq!(self.window.is_ready(), self.ready);
    }
  }
}

fn drive(capacity: usize, open: bool, items: u64, draws: &[u16]) {
  let mut drive = Drive::new(capacity, open, items);
  drive.check_step();
  let mut steps_made = 0_usize;
  for &draw in draws {
    if !drive.interrupted && draw.is_multiple_of(128) {
      steps_made += 1;
      assert!(steps_made <= 1_000, "the schedule passed 1,000 steps");
      drive.run_step(Step::Interrupt);
      drive.check_step();
    } else {
      let available = drive.available_steps(draw);
      if !available.is_empty() {
        let chosen = available[(draw as usize) % available.len()];
        steps_made += 1;
        assert!(steps_made <= 1_000, "the schedule passed 1,000 steps");
        drive.run_step(chosen);
        drive.check_step();
      }
    }
  }
  while let Some(step) = drive.next_drain_step() {
    steps_made += 1;
    assert!(steps_made <= 1_000, "the schedule passed 1,000 steps");
    drive.run_step(step);
    drive.check_step();
  }
  assert!(
    drive.members.iter().all(|hand| matches!(hand, Hand::Free)),
    "a member still held work when no step was left"
  );
  for &ordinal in &drive.popped {
    assert_eq!(
      drive.settled[ordinal as usize], 1,
      "a popped item was not settled once"
    );
  }
  if !drive.interrupted {
    assert_eq!(drive.next_front, items);
    assert_eq!(drive.advanced, items);
  }
  assert!(
    drive.value_returns.iter().all(|&count| count == 1),
    "every value handed to the window must come back once"
  );
}

proptest! {
  #[test]
  #[cfg_attr(miri, ignore)]
  fn p18_to_p21_hold_over_random_schedules(
    capacity in 1_usize..=3,
    open in any::<bool>(),
    items in 1_u64..=8,
    draws in vec(any::<u16>(), 256),
  ) {
    drive(capacity, open, items, &draws);
  }
}
