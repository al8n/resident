use core::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use super::{
  Action::{DropState, Exit, Explain, Interrupt, Isolate, Lend, Quarantine, Refuse, Rest, Settle},
  *,
};
use crate::{
  Generation, MemberIndex,
  OutcomeKind::{Blamed, Displaced, Faulted, Forgotten, Quarantined, Withdrawn},
};

const OK: Input = Input::CallReturned(Ok(()));
const RECOVERABLE: Input = Input::CallReturned(Err(Fault::Recoverable(())));
const FATAL: Input = Input::CallReturned(Err(Fault::Fatal(())));

fn member(generation: u64) -> Member {
  Member::new(MemberIndex::new(0), Generation::new(generation))
}

/// What `input` calls for, appended to a list of its own.
fn handle(ledger: &mut Ledger, input: Input) -> Vec<Action> {
  let mut actions = Vec::new();
  ledger.handle(input, &mut actions);
  actions
}

/// A ledger of a member of generation 1, whose turn of `kind` lent `count` entries and was told
/// `doors`.
fn turn(
  kind: TurnKind,
  second: bool,
  count: usize,
  doors: impl IntoIterator<Item = Input>,
) -> Ledger {
  let mut ledger = Ledger::new(member(1));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind,
      second,
      entries: vec![None; count],
    },
  );
  assert_eq!(began, [Lend]);
  for input in doors {
    assert!(handle(&mut ledger, input).is_empty());
  }
  ledger
}

/// The fact of a loss of the member of generation 1, as the ledger writes it.
fn lost(kind: LossKind, turn: TurnKind, left: usize, blamed: bool) -> Action {
  Action::Report(Fact::Lost {
    member: member(1),
    kind,
    turn,
    left,
    blamed,
    explains: None,
    reason: Utf8Bytes::new(),
  })
}

/// The fact of a recovery of the member of generation 1.
fn recovered(stage: Stage) -> Action {
  Action::Report(Fact::Recovered {
    member: member(1),
    stage,
  })
}

#[test]
fn a_withdrawn_entry_and_a_quarantined_one_are_refused_and_the_rest_is_lent() {
  let mut ledger = Ledger::new(member(1));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![None, Some(Withdrawn), None, Some(Quarantined)],
    },
  );
  assert_eq!(began, [Refuse(1, Withdrawn), Refuse(3, Quarantined), Lend]);
}

#[test]
fn a_batch_whose_every_entry_is_refused_lends_nothing_and_ends_the_turn() {
  let mut ledger = Ledger::new(member(1));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![Some(Quarantined), Some(Withdrawn)],
    },
  );
  assert_eq!(began, [Refuse(0, Quarantined), Refuse(1, Withdrawn)]);
  let next = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![None],
    },
  );
  assert_eq!(next, [Lend]);
}

#[test]
fn a_refused_item_of_a_stream_interrupts_it() {
  let mut ledger = Ledger::new(member(1));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Stream,
      second: false,
      entries: vec![Some(Withdrawn)],
    },
  );
  assert_eq!(began, [Refuse(0, Withdrawn), Interrupt(Withdrawn)]);
}

#[test]
fn a_fresh_turn_that_returns_ok_forgets_what_is_left() {
  let mut ledger = turn(TurnKind::Fresh, false, 3, [Input::Answered(1)]);
  assert_eq!(
    handle(&mut ledger, OK),
    [
      Settle(0, Forgotten),
      Settle(2, Forgotten),
      recovered(Stage::Work)
    ]
  );
}

#[test]
fn the_ledger_appends_to_what_its_driver_hands_in() {
  let mut ledger = Ledger::new(member(1));
  let mut actions = vec![Exit];
  ledger.handle(
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![Some(Withdrawn), None, None],
    },
    &mut actions,
  );
  assert_eq!(actions, [Exit, Refuse(0, Withdrawn), Lend]);
  ledger.handle(Input::Answered(0), &mut actions);
  ledger.handle(OK, &mut actions);
  assert_eq!(
    actions,
    [
      Exit,
      Refuse(0, Withdrawn),
      Lend,
      Settle(1, Forgotten),
      recovered(Stage::Work)
    ]
  );
}

#[test]
fn a_suspects_turn_that_returns_ok_forgets_its_item() {
  let mut ledger = turn(TurnKind::Suspect, false, 1, []);
  assert_eq!(handle(&mut ledger, OK), [Settle(0, Forgotten)]);
}

#[test]
fn a_streams_turn_that_returns_ok_forgets_its_item() {
  let mut ledger = turn(TurnKind::Stream, false, 1, []);
  assert_eq!(
    handle(&mut ledger, OK),
    [Settle(0, Forgotten), recovered(Stage::Work)]
  );
}

#[test]
fn a_prepare_that_returns_ok_rests() {
  let mut ledger = turn(TurnKind::Prepare, false, 1, []);
  assert_eq!(handle(&mut ledger, OK), [Rest, recovered(Stage::Prepare)]);
}

#[test]
fn an_advance_that_returns_ok_forgets_its_item() {
  let mut ledger = turn(TurnKind::Advance, false, 1, []);
  assert_eq!(
    handle(&mut ledger, OK),
    [Settle(0, Forgotten), recovered(Stage::Advance)]
  );
}

#[test]
fn a_fresh_turn_that_fails_recoverably_reads_faulted() {
  let mut ledger = turn(TurnKind::Fresh, false, 3, [Input::Answered(0)]);
  assert_eq!(
    handle(&mut ledger, RECOVERABLE),
    [Settle(1, Faulted), Settle(2, Faulted)]
  );
}

#[test]
fn a_suspects_turn_that_fails_recoverably_reads_faulted() {
  let mut ledger = turn(TurnKind::Suspect, false, 1, []);
  assert_eq!(handle(&mut ledger, RECOVERABLE), [Settle(0, Faulted)]);
}

#[test]
fn a_streams_turn_that_fails_recoverably_reads_faulted() {
  let mut ledger = turn(TurnKind::Stream, false, 1, []);
  assert_eq!(handle(&mut ledger, RECOVERABLE), [Settle(0, Faulted)]);
}

#[test]
fn a_prepare_that_fails_recoverably_rests() {
  let mut ledger = turn(TurnKind::Prepare, false, 1, []);
  assert_eq!(handle(&mut ledger, RECOVERABLE), [Rest]);
}

#[test]
fn an_advance_that_fails_recoverably_reads_faulted() {
  let mut ledger = turn(TurnKind::Advance, false, 1, []);
  assert_eq!(handle(&mut ledger, RECOVERABLE), [Settle(0, Faulted)]);
}

#[test]
fn a_fresh_turn_lost_by_its_word_isolates_what_emitted_nothing() {
  let mut ledger = turn(
    TurnKind::Fresh,
    false,
    3,
    [Input::Emitted(0), Input::Answered(1)],
  );
  assert_eq!(
    handle(&mut ledger, FATAL),
    [
      Settle(0, Displaced),
      Isolate(2),
      DropState,
      lost(LossKind::Declared, TurnKind::Fresh, 2, false),
      Exit
    ]
  );

  let mut alone = turn(TurnKind::Fresh, false, 1, []);
  assert_eq!(
    handle(&mut alone, FATAL),
    [
      Isolate(0),
      DropState,
      lost(LossKind::Declared, TurnKind::Fresh, 1, false),
      Exit
    ]
  );
}

#[test]
fn a_suspects_turn_lost_by_its_word_displaces_its_item() {
  let mut ledger = turn(TurnKind::Suspect, false, 1, []);
  assert_eq!(
    handle(&mut ledger, FATAL),
    [
      Settle(0, Displaced),
      DropState,
      lost(LossKind::Declared, TurnKind::Suspect, 1, false),
      Exit
    ]
  );
}

#[test]
fn a_streams_turn_lost_by_its_word_displaces_its_item() {
  let mut ledger = turn(TurnKind::Stream, false, 1, []);
  assert_eq!(
    handle(&mut ledger, FATAL),
    [
      Settle(0, Displaced),
      DropState,
      lost(LossKind::Declared, TurnKind::Stream, 1, false),
      Exit
    ]
  );
}

#[test]
fn a_first_prepare_lost_by_its_word_is_prepared_again() {
  let mut ledger = turn(TurnKind::Prepare, false, 1, []);
  assert_eq!(
    handle(&mut ledger, FATAL),
    [
      Isolate(0),
      DropState,
      lost(LossKind::Declared, TurnKind::Prepare, 1, false),
      Exit
    ]
  );
}

#[test]
fn an_advance_lost_by_its_word_displaces_its_item() {
  let mut ledger = turn(TurnKind::Advance, false, 1, []);
  assert_eq!(
    handle(&mut ledger, FATAL),
    [
      Settle(0, Displaced),
      DropState,
      lost(LossKind::Declared, TurnKind::Advance, 1, false),
      Exit
    ]
  );
}

#[test]
fn a_fresh_panic_with_none_left_blames_nobody() {
  let mut ledger = turn(
    TurnKind::Fresh,
    false,
    2,
    [Input::Answered(0), Input::Answered(1)],
  );
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      DropState,
      lost(LossKind::Panicked, TurnKind::Fresh, 0, false),
      Exit
    ]
  );
}

#[test]
fn a_fresh_panic_with_one_left_blames_it_whether_it_emitted_or_not() {
  let mut ledger = turn(
    TurnKind::Fresh,
    false,
    2,
    [Input::Answered(0), Input::Emitted(1)],
  );
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      Quarantine(1),
      Settle(1, Blamed),
      DropState,
      lost(LossKind::Panicked, TurnKind::Fresh, 1, true),
      Exit
    ]
  );
}

#[test]
fn a_fresh_panic_with_several_left_isolates_what_emitted_nothing() {
  let mut ledger = turn(TurnKind::Fresh, false, 3, [Input::Emitted(0)]);
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      Settle(0, Displaced),
      Isolate(1),
      Isolate(2),
      DropState,
      lost(LossKind::Panicked, TurnKind::Fresh, 3, false),
      Exit
    ]
  );
}

#[test]
fn a_losss_actions_are_reserved_at_once() {
  // A hundred entries call for more actions than the reserve of a doubling list would stop at.
  let mut ledger = turn(TurnKind::Fresh, false, 100, []);
  let actions = handle(&mut ledger, Input::Panicked);
  assert_eq!(actions.len(), 103);
  assert!(
    actions.capacity() < 128,
    "a loss's list grew {} places by doubling",
    actions.capacity()
  );
}

#[test]
fn a_suspects_panic_blames_it_and_explains_its_batch() {
  let mut ledger = turn(TurnKind::Suspect, false, 1, []);
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      Quarantine(0),
      Settle(0, Blamed),
      DropState,
      Explain,
      lost(LossKind::Panicked, TurnKind::Suspect, 1, true),
      Exit
    ]
  );
}

#[test]
fn a_streams_panic_blames_its_item() {
  let mut ledger = turn(TurnKind::Stream, false, 1, []);
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      Quarantine(0),
      Settle(0, Blamed),
      DropState,
      lost(LossKind::Panicked, TurnKind::Stream, 1, true),
      Exit
    ]
  );
}

#[test]
fn a_prepares_panic_blames_its_item() {
  let mut ledger = turn(TurnKind::Prepare, true, 1, []);
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      Quarantine(0),
      Settle(0, Blamed),
      DropState,
      lost(LossKind::Panicked, TurnKind::Prepare, 1, true),
      Exit
    ]
  );
}

#[test]
fn an_advances_panic_blames_its_item() {
  let mut ledger = turn(TurnKind::Advance, false, 1, []);
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      Quarantine(0),
      Settle(0, Blamed),
      DropState,
      lost(LossKind::Panicked, TurnKind::Advance, 1, true),
      Exit
    ]
  );
}

#[test]
fn a_stages_first_ok_after_a_loss_is_reported_once() {
  let mut ledger = turn(TurnKind::Fresh, false, 1, []);
  assert_eq!(
    handle(&mut ledger, OK),
    [Settle(0, Forgotten), recovered(Stage::Work)]
  );
  assert_eq!(
    handle(
      &mut ledger,
      Input::Began {
        kind: TurnKind::Fresh,
        second: false,
        entries: vec![None],
      }
    ),
    [Lend]
  );
  assert_eq!(handle(&mut ledger, OK), [Settle(0, Forgotten)]);
}

#[test]
fn no_recovery_is_reported_in_the_first_generation() {
  let mut ledger = Ledger::new(member(0));
  assert_eq!(
    handle(
      &mut ledger,
      Input::Began {
        kind: TurnKind::Advance,
        second: false,
        entries: vec![None],
      }
    ),
    [Lend]
  );
  assert_eq!(handle(&mut ledger, OK), [Settle(0, Forgotten)]);
}

#[test]
fn a_suspects_ok_recovers_nothing_and_leaves_the_stage_to_a_fresh_turn() {
  let mut ledger = turn(TurnKind::Suspect, false, 1, []);
  assert_eq!(handle(&mut ledger, OK), [Settle(0, Forgotten)]);
  assert_eq!(
    handle(
      &mut ledger,
      Input::Began {
        kind: TurnKind::Fresh,
        second: false,
        entries: vec![None],
      }
    ),
    [Lend]
  );
  assert_eq!(
    handle(&mut ledger, OK),
    [Settle(0, Forgotten), recovered(Stage::Work)]
  );
}

#[test]
fn a_recoverable_fault_recovers_nothing() {
  let mut ledger = turn(TurnKind::Prepare, false, 1, []);
  assert_eq!(handle(&mut ledger, RECOVERABLE), [Rest]);
  assert_eq!(
    handle(
      &mut ledger,
      Input::Began {
        kind: TurnKind::Prepare,
        second: false,
        entries: vec![None],
      }
    ),
    [Lend]
  );
  assert_eq!(handle(&mut ledger, OK), [Rest, recovered(Stage::Prepare)]);
}

#[test]
fn after_a_refusal_a_position_is_a_place_among_the_entries_lent() {
  let mut ledger = Ledger::new(member(1));
  let began = handle(
    &mut ledger,
    Input::Began {
      kind: TurnKind::Fresh,
      second: false,
      entries: vec![Some(Withdrawn), None, None],
    },
  );
  assert_eq!(began, [Refuse(0, Withdrawn), Lend]);
  assert!(handle(&mut ledger, Input::Answered(0)).is_empty());
  assert_eq!(
    handle(&mut ledger, OK),
    [Settle(1, Forgotten), recovered(Stage::Work)]
  );
}

#[test]
fn an_emit_after_its_answer_is_a_defect_and_answers_nothing() {
  let mut ledger = turn(TurnKind::Fresh, false, 1, [Input::Answered(0)]);
  let emitted = catch_unwind(AssertUnwindSafe(|| handle(&mut ledger, Input::Emitted(0)))).ok();
  // A build with `debug_assert!` refuses it by a panic; one without answers nothing.
  let refused = if cfg!(debug_assertions) {
    None
  } else {
    Some(Vec::new())
  };
  assert_eq!(emitted, refused);
}

#[test]
fn p12_an_item_is_prepared_again_at_most_once() {
  let mut ledger = turn(TurnKind::Prepare, true, 1, []);
  assert_eq!(
    handle(&mut ledger, FATAL),
    [
      Settle(0, Displaced),
      DropState,
      lost(LossKind::Declared, TurnKind::Prepare, 1, false),
      Exit
    ]
  );
}

/// What stands against one entry of a case; and, where it is lent, what the body does with it.
#[derive(Debug, Clone, Copy)]
enum Entry {
  Refused(OutcomeKind),
  Lent { emits: bool, answered: bool },
}

/// How a case's call ends.
#[derive(Debug, Clone, Copy)]
enum End {
  Returned,
  Recoverable,
  Fatal,
  Panicked,
}

/// One case of the enumeration: one turn.
#[derive(Debug)]
struct Case {
  kind: TurnKind,
  second: bool,
  entries: Vec<Entry>,
  /// Whether every emit comes first, twice each, and then the answers, from the last entry to the
  /// first. Else each entry is told in turn, its emit before its answer.
  emits_first: bool,
  end: End,
}

impl Case {
  /// What the body does with each entry that is lent, at its position: whether it emits, and
  /// whether it is answered.
  fn lent(&self) -> Vec<(bool, bool)> {
    self
      .entries
      .iter()
      .filter_map(|entry| match *entry {
        Entry::Lent { emits, answered } => Some((emits, answered)),
        Entry::Refused(_) => None,
      })
      .collect()
  }

  /// The case's inputs, in order. `Input` is not `Clone`, so each run builds its own.
  fn inputs(&self) -> Vec<Input> {
    let entries = self
      .entries
      .iter()
      .map(|entry| match *entry {
        Entry::Refused(why) => Some(why),
        Entry::Lent { .. } => None,
      })
      .collect();
    let mut inputs = vec![Input::Began {
      kind: self.kind,
      second: self.second,
      entries,
    }];
    let lent = self.lent();
    if lent.is_empty() {
      return inputs;
    }
    if self.emits_first {
      for (at, &(emits, _)) in lent.iter().enumerate() {
        if emits {
          inputs.push(Input::Emitted(at));
          inputs.push(Input::Emitted(at));
        }
      }
      for (at, &(_, answered)) in lent.iter().enumerate().rev() {
        if answered {
          inputs.push(Input::Answered(at));
        }
      }
    } else {
      for (at, &(emits, answered)) in lent.iter().enumerate() {
        if emits {
          inputs.push(Input::Emitted(at));
        }
        if answered {
          inputs.push(Input::Answered(at));
        }
      }
    }
    inputs.push(match self.end {
      End::Returned => OK,
      End::Recoverable => RECOVERABLE,
      End::Fatal => FATAL,
      End::Panicked => Input::Panicked,
    });
    inputs
  }
}

/// Every sequence of `count` entries, each one of `options`.
fn sequences(options: &[Entry], count: usize) -> Vec<Vec<Entry>> {
  let mut sequences = vec![Vec::new()];
  for _ in 0..count {
    let mut longer = Vec::new();
    for sequence in &sequences {
      for &option in options {
        let mut next = sequence.clone();
        next.push(option);
        longer.push(next);
      }
    }
    sequences = longer;
  }
  sequences
}

/// Every case: every kind, with one entry, or one to three for a fresh turn; each entry refused
/// either way, or lent, and then, but in a `prepare`, emitting or not and answered or not; both
/// orders of the doors; `second` both ways, for a `prepare` alone; and each of the four ends.
fn cases() -> Vec<Case> {
  let kinds = [
    TurnKind::Fresh,
    TurnKind::Suspect,
    TurnKind::Stream,
    TurnKind::Prepare,
    TurnKind::Advance,
  ];
  let ends = [End::Returned, End::Recoverable, End::Fatal, End::Panicked];
  let mut cases = Vec::new();
  for kind in kinds {
    let mut options = vec![Entry::Refused(Withdrawn), Entry::Refused(Quarantined)];
    let doors: &[bool] = if kind == TurnKind::Prepare {
      &[false]
    } else {
      &[false, true]
    };
    for &emits in doors {
      for &answered in doors {
        options.push(Entry::Lent { emits, answered });
      }
    }
    let counts = if kind == TurnKind::Fresh {
      1..=3
    } else {
      1..=1
    };
    let seconds: &[bool] = if kind == TurnKind::Prepare {
      &[false, true]
    } else {
      &[false]
    };
    for count in counts {
      for entries in sequences(&options, count) {
        for &second in seconds {
          for emits_first in [false, true] {
            for end in ends {
              cases.push(Case {
                kind,
                second,
                entries: entries.clone(),
                emits_first,
                end,
              });
            }
          }
        }
      }
    }
  }
  cases
}

/// Every action that `case`'s inputs answer, in order.
fn run(ledger: &mut Ledger, case: &Case) -> Vec<Action> {
  case
    .inputs()
    .into_iter()
    .flat_map(|input| handle(ledger, input))
    .collect()
}

/// Runs every case on a ledger of its own, of a member of generation 1, and hands `check` each
/// run's actions. A case whose first run lost no state is run once more, on the same ledger.
fn enumerate(mut check: impl FnMut(&Case, &[Action])) {
  for case in cases() {
    let mut ledger = Ledger::new(member(1));
    let first = run(&mut ledger, &case);
    check(&case, &first);
    if !first.contains(&Exit) {
      let again = run(&mut ledger, &case);
      check(&case, &again);
    }
  }
}

#[test]
#[cfg_attr(miri, ignore)]
fn p1_every_entry_is_spoken_for_exactly_once() {
  enumerate(|case, actions| {
    let lent = case.lent();
    let mut refused = vec![0_usize; case.entries.len()];
    let mut spoken = lent
      .iter()
      .map(|&(_, answered)| usize::from(answered))
      .collect::<Vec<_>>();
    for action in actions {
      match *action {
        Refuse(at, _) => {
          assert!(at < refused.len(), "{case:?}: {actions:?}");
          refused[at] += 1;
        }
        Settle(at, _) | Isolate(at) => {
          assert!(at < spoken.len(), "{case:?}: {actions:?}");
          spoken[at] += 1;
        }
        Quarantine(at) => assert!(at < spoken.len(), "{case:?}: {actions:?}"),
        Rest => {
          assert_eq!(spoken.len(), 1, "{case:?}: {actions:?}");
          spoken[0] += 1;
        }
        _ => {}
      }
    }
    for (entry, &count) in case.entries.iter().zip(&refused) {
      let expected = usize::from(matches!(entry, Entry::Refused(_)));
      assert_eq!(count, expected, "{case:?}: {actions:?}");
    }
    assert!(
      spoken.iter().all(|&count| count == 1),
      "{case:?}: {actions:?}"
    );
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn p12_a_suspect_is_never_asked_again() {
  enumerate(|case, actions| {
    if case.kind == TurnKind::Suspect {
      assert!(
        !actions.iter().any(|action| matches!(action, Isolate(_))),
        "{case:?}: {actions:?}"
      );
    }
  });
}

#[test]
#[cfg_attr(miri, ignore)]
fn p12_an_item_that_emitted_is_never_asked_again() {
  enumerate(|case, actions| {
    let lent = case.lent();
    for action in actions {
      if let Isolate(at) = *action {
        assert!(!lent[at].0, "{case:?}: {actions:?}");
      }
    }
  });
}

#[test]
fn an_entry_given_up_is_left_by_nobody() {
  // An entry answered and an entry given up: the call's return leaves the third alone.
  let mut ledger = turn(
    TurnKind::Fresh,
    false,
    3,
    [Input::Answered(0), Input::GivenUp(1)],
  );
  assert_eq!(
    handle(&mut ledger, OK),
    [Settle(2, Forgotten), recovered(Stage::Work)]
  );

  // At a loss, an entry given up is neither blamed nor asked again.
  let mut ledger = turn(TurnKind::Fresh, false, 1, [Input::GivenUp(0)]);
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      DropState,
      lost(LossKind::Panicked, TurnKind::Fresh, 0, false),
      Exit,
    ]
  );
}

#[test]
fn a_loss_beside_an_entry_given_up_is_blamed_on_nobody() {
  // The entry left emitted nothing: it is asked again, alone.
  let mut ledger = turn(TurnKind::Fresh, false, 2, [Input::GivenUp(0)]);
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      Isolate(1),
      DropState,
      lost(LossKind::Panicked, TurnKind::Fresh, 1, false),
      Exit,
    ]
  );

  // It had emitted: it is displaced.
  let mut ledger = turn(
    TurnKind::Fresh,
    false,
    2,
    [Input::Emitted(1), Input::GivenUp(0)],
  );
  assert_eq!(
    handle(&mut ledger, Input::Panicked),
    [
      Settle(1, Displaced),
      DropState,
      lost(LossKind::Panicked, TurnKind::Fresh, 1, false),
      Exit,
    ]
  );
}
