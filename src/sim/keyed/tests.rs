use core::{cell::Cell, time::Duration};
use std::{rc::Rc, sync::Arc};

use fairlane::Moment;
use proptest::{
  prelude::*,
  test_runner::{RngSeed, TestRunner},
};

use super::super::{
  Sim,
  field::{KeyedField, Trace},
  freeze::landings,
  plan::{Act, DropAct, Gate, Plan},
  run::{Draw, DrawnStop, Script, Timed, drawn_stop},
};
use crate::{
  Displacement, Event, Fate, Generation, Member, MemberIndex, OutcomeKind, Priority, Refused,
  Stopping, Unanswered,
  entry::tests::at_the_count,
  fixtures::Entry as Logged,
  keyed::{Mobility, Movable, Pinned},
  member::Mark,
  supervisor::MemberKind,
};

const SECOND: Duration = Duration::from_secs(1);

fn end<M: Mobility<Trace>>(sim: &mut Sim<KeyedField<M>>) {
  sim.end_input();
  let next = Duration::from_nanos(sim.now().as_nanos()) + SECOND;
  sim.advance(next);
  sim.finished();
}

#[test]
fn road_a_refusal_interrupts_the_stream() {
  // Withdrawn item 2 of 4 interrupts items 3 and 4 as Displaced(Withdrawn); body sees neither.
  {
    let g1 = Gate(1);
    let plan = Plan::standing(MemberKind::Thread, 2)
      .address(1, 10, None, false)
      .address(2, 10, None, false)
      .address(3, 10, None, false)
      .address(4, 10, None, true)
      .acts(1, &[Act::Stall(g1)])
      .let_go_before_send(2);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    sim.send(Priority::Batch, 2);
    sim.send(Priority::Batch, 3);
    sim.send(Priority::Batch, 4);
    sim.open(g1);
    sim.settle();

    assert_eq!(sim.outcome(1), Some(Ok(1)));
    assert_eq!(sim.outcome(2), Some(Err(Unanswered::Withdrawn)));
    assert_eq!(
      sim.outcome(3),
      Some(Err(Unanswered::Displaced(Displacement::Withdrawn)))
    );
    assert_eq!(
      sim.outcome(4),
      Some(Err(Unanswered::Displaced(Displacement::Withdrawn)))
    );
    let stream = sim.stream_of(1).expect("item 1 had a stream");
    let seen: Vec<u64> = sim
      .seen_by_stream(stream)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(seen, [1]);
    end(&mut sim);
  }

  // Quarantined item 2 of 4 interrupts items 3 and 4 as Displaced(Quarantined); body sees neither.
  {
    let g1 = Gate(2);
    let plan = Plan::standing(MemberKind::Thread, 2)
      .address(100, 99, None, true)
      .acts(100, &[Act::Panic])
      .fingerprint(100, 7)
      .address(1, 10, None, false)
      .address(2, 10, None, false)
      .address(3, 10, None, false)
      .address(4, 10, None, true)
      .acts(1, &[Act::Stall(g1)])
      .fingerprint(2, 7);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    // Blame fingerprint 7 on key 99 first.
    sim.send(Priority::Batch, 100);
    sim.settle();
    assert!(matches!(sim.outcome(100), Some(Err(Unanswered::Blamed(_)))));
    // Rebuild the lost member.
    sim.advance(SECOND);

    sim.send(Priority::Batch, 1);
    sim.settle();
    // Reserve item 2 before quarantine check at send, or send item 2 via reserved permit after
    // queuing items 3 and 4 so item 2's send interrupts the open stream!
    sim.reserve(Priority::Batch, 2).expect("reserve 2");
    sim.send(Priority::Batch, 3);
    sim.send(Priority::Batch, 4);
    let err = sim
      .send_reserved(2)
      .expect_err("quarantined send hands item back");
    assert!(matches!(err.refused(), Refused::Quarantined(_)));
    sim.open(g1);
    sim.settle();

    assert_eq!(sim.outcome(1), Some(Ok(1)));
    assert!(matches!(
      sim.outcome(3),
      Some(Err(Unanswered::Displaced(Displacement::Quarantined(_))))
    ));
    assert!(matches!(
      sim.outcome(4),
      Some(Err(Unanswered::Displaced(Displacement::Quarantined(_))))
    ));
    let stream = sim.stream_of(1).expect("item 1 had a stream");
    let seen: Vec<u64> = sim
      .seen_by_stream(stream)
      .into_iter()
      .map(|(id, ..)| id)
      .collect();
    assert_eq!(seen, [1]);
    end(&mut sim);
  }
}

#[test]
fn road_b_one_queue_keeps_order_across_lanes() {
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, false)
    .address(3, 10, None, true)
    .acts(1, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  sim.send(Priority::Batch, 1);
  sim.settle();
  // Queue item 2 in Batch and item 3 in Interactive (urgent) while item 1 holds the stream.
  sim.send(Priority::Batch, 2);
  sim.send(Priority::Interactive, 3);
  sim.open(g1);
  sim.settle();

  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  let stream = sim.stream_of(1).expect("stream");
  let seen: Vec<u64> = sim
    .seen_by_stream(stream)
    .into_iter()
    .map(|(id, ..)| id)
    .collect();
  assert_eq!(seen, [1, 2, 3]);
  end(&mut sim);
}

#[test]
fn road_c_next_stream_waits_behind_ending_stream() {
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, true)
    .address(3, 10, None, true)
    .acts(1, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  sim.send(Priority::Batch, 1);
  sim.settle();
  // Queue ending item 2, then open next stream with item 3 while item 2 is queued.
  sim.send(Priority::Batch, 2);
  sim.send(Priority::Batch, 3);
  sim.settle();

  // Item 3 must NOT be worked while stream 1 is still active.
  let s1 = sim.stream_of(1).expect("s1");
  let s2 = sim.stream_of(3).expect("s2");
  assert_ne!(s1, s2);
  assert_eq!(sim.outcome(3), None);
  assert!(sim.seen_by_stream(s2).is_empty());

  sim.open(g1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  let seen1 = sim.seen_by_stream(s1);
  let seen2 = sim.seen_by_stream(s2);
  assert_eq!(seen1.len(), 2);
  assert_eq!(seen2.len(), 1);
  // Fresh state: different trace ids!
  assert_ne!(seen1[0].2, seen2[0].2);
  end(&mut sim);
}

#[test]
fn road_h_next_stream_waits_behind_released_stream() {
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, Some(1), false)
    .address(2, 10, Some(1), true)
    .address(3, 10, Some(2), true)
    .acts(1, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  sim.send(Priority::Batch, 1);
  sim.settle();
  // Queue ending item 2 (sealing stream 1 as Last) and open stream 2 (scope 2) behind it.
  sim.send(Priority::Batch, 2);
  sim.send(Priority::Batch, 3);
  sim.settle();
  let s1 = sim.stream_of(1).expect("s1");
  let s2 = sim.stream_of(3).expect("s2");
  assert_ne!(s1, s2);

  // Release scope 1 while item 1 is still on g1 and item 2 is queued.
  assert_eq!(sim.release_scopes(|&s| s == 1), 1);
  sim.settle();
  assert_eq!(
    sim.outcome(2),
    Some(Err(Unanswered::Displaced(Displacement::Released)))
  );
  // Stream 2 still waits until stream 1's turn ends and its state drops.
  assert_eq!(sim.outcome(3), None);

  sim.open(g1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  assert_ne!(sim.seen_by_stream(s1)[0].2, sim.seen_by_stream(s2)[0].2);
  end(&mut sim);
}

#[test]
fn road_c_prime_dropped_ending_reserve_behind_later_stream() {
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, true)
    .address(3, 10, None, true)
    .acts(1, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  sim.send(Priority::Batch, 1);
  sim.settle();
  // Reserve ending item 2, then open later stream with item 3 behind it.
  sim.reserve(Priority::Batch, 2).expect("reserve ending 2");
  sim.send(Priority::Batch, 3);
  // Drop ending reserve 2 while stream 2 waits behind stream 1.
  sim.drop_reserve(2);
  sim.open(g1);
  sim.settle();

  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  let s1 = sim.stream_of(1).expect("s1");
  let s2 = sim.stream_of(3).expect("s2");
  assert_ne!(s1, s2);
  assert_eq!(
    sim.ended_fate(s1).map(|(f, _)| f),
    Some(Fate::GivenUp(OutcomeKind::Displaced))
  );
  assert_eq!(sim.ended_fate(s2).map(|(f, _)| f), Some(Fate::Whole));
  assert_ne!(sim.seen_by_stream(s1)[0].2, sim.seen_by_stream(s2)[0].2);
  end(&mut sim);
}

#[test]
fn road_c_double_prime_dropped_ending_reserve_alone() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, true)
    .address(3, 10, None, true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));

  // Reserve ending item 2, then drop it with NO later stream behind it.
  sim.reserve(Priority::Batch, 2).expect("reserve ending 2");
  sim.drop_reserve(2);
  sim.settle();

  // Re-send ending item 3: must join the SAME stream, use the SAME state, and read is_last.
  sim.send(Priority::Batch, 3);
  sim.settle();
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  let s1 = sim.stream_of(1).expect("s1");
  let s3 = sim.stream_of(3).expect("s3");
  assert_eq!(s1, s3, "re-sent ending item must rejoin the same stream");
  let seen = sim.seen_by_stream(s1);
  assert_eq!(seen.len(), 2);
  assert_eq!(seen[0].0, 1);
  assert!(!seen[0].1);
  assert_eq!(seen[1].0, 3);
  assert!(seen[1].1);
  assert_eq!(seen[0].2, seen[1].2, "must run on the same stream state");
  assert_eq!(sim.ended_fate(s1).map(|(f, _)| f), Some(Fate::Whole));
  end(&mut sim);
}

#[test]
fn road_d_release_over_queued_item() {
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, Some(1), false)
    .address(2, 10, Some(1), false)
    .acts(1, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.send(Priority::Batch, 2);

  assert_eq!(sim.release_scopes(|&s| s == 1), 1);
  sim.open(g1);
  sim.settle();

  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(
    sim.outcome(2),
    Some(Err(Unanswered::Displaced(Displacement::Released)))
  );
  let s1 = sim.stream_of(1).expect("s1");
  let seen: Vec<u64> = sim
    .seen_by_stream(s1)
    .into_iter()
    .map(|(id, ..)| id)
    .collect();
  assert_eq!(seen, [1]);
  end(&mut sim);
}

#[test]
fn road_e_capped_opening_leaves_tombstone() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .max_streams(Some(1))
    .address(1, 1, None, false)
    .address(2, 2, None, false)
    .address(3, 1, None, true)
    .address(4, 2, None, false)
    .address(5, 2, None, true)
    .address(6, 2, None, true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Key 1 occupies the single open-stream slot.
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));

  // Key 2 is refused Capped, leaving a tombstone.
  sim.send(Priority::Batch, 2);
  assert!(matches!(
    sim.refusal(2),
    Some(Refused::Displaced(Displacement::Capped))
  ));

  // End key 1 so the slot is free again.
  sim.send(Priority::Batch, 3);
  sim.settle();
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  assert_eq!(sim.open_streams(), 0);

  // Key 2's tombstone STILL refuses non-ending item 4 as Capped even though a slot is free!
  sim.send(Priority::Batch, 4);
  assert!(matches!(
    sim.refusal(4),
    Some(Refused::Displaced(Displacement::Capped))
  ));

  // Key 2's ending item 5 reads Capped and removes the tombstone.
  sim.send(Priority::Batch, 5);
  assert!(matches!(
    sim.refusal(5),
    Some(Refused::Displaced(Displacement::Capped))
  ));

  // Now key 2 item 6 opens a fresh stream and succeeds.
  sim.send(Priority::Batch, 6);
  sim.settle();
  assert_eq!(sim.outcome(6), Some(Ok(6)));
  end(&mut sim);
}

#[test]
fn road_i_unopened_queue_leaves_tombstone() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .unopened(2)
    .address(1, 2, None, false)
    .address(2, 2, None, false)
    .address(3, 2, None, true)
    .address(4, 2, None, true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // First item for key 2 fails to open a queue -> Unopened tombstone.
  sim.send(Priority::Batch, 1);
  assert!(matches!(
    sim.refusal(1),
    Some(Refused::Displaced(Displacement::Unopened))
  ));

  // Allow the opener to succeed again: the tombstone MUST still refuse item 2 as Unopened.
  sim.table().refuse_open_when(|_| false);
  sim.send(Priority::Batch, 2);
  assert!(matches!(
    sim.refusal(2),
    Some(Refused::Displaced(Displacement::Unopened))
  ));

  // Ending item 3 reads Unopened and clears the tombstone.
  sim.send(Priority::Batch, 3);
  assert!(matches!(
    sim.refusal(3),
    Some(Refused::Displaced(Displacement::Unopened))
  ));

  // Now item 4 opens a fresh stream and succeeds.
  sim.send(Priority::Batch, 4);
  sim.settle();
  assert_eq!(sim.outcome(4), Some(Ok(4)));
  end(&mut sim);
}

#[test]
fn road_f_earlier_scope_is_superseded() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, Some(2), false)
    .address(2, 10, Some(1), false)
    .address(3, 10, Some(2), true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));

  sim.send(Priority::Batch, 2);
  assert!(matches!(
    sim.refusal(2),
    Some(Refused::Displaced(Displacement::Superseded))
  ));

  sim.send(Priority::Batch, 3);
  sim.settle();
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  end(&mut sim);
}

#[test]
fn road_f_prime_earlier_scope_is_superseded_after_later_leaves() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, Some(2), true)
    .address(2, 10, Some(1), false);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Scope 2 stream finishes and leaves the table.
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.open_streams(), 0);

  // Earlier scope 1 is STILL superseded after scope 2's stream has left.
  sim.send(Priority::Batch, 2);
  assert!(matches!(
    sim.refusal(2),
    Some(Refused::Displaced(Displacement::Superseded))
  ));
  end(&mut sim);
}

#[test]
fn road_f_double_prime_out_of_order_release() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, Some(1), true)
    .address(2, 10, Some(2), true)
    .address(3, 10, Some(1), false)
    .address(4, 10, Some(1), true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Key 10 sees scope 1, then scope 2 (both finish).
  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Ok(2)));

  // Release latest scope 2 first (out of order): scope 1 is still remembered so the line stays!
  assert_eq!(sim.release_scopes(|&s| s == 2), 0);
  sim.send(Priority::Batch, 3);
  assert!(matches!(
    sim.refusal(3),
    Some(Refused::Displaced(Displacement::Superseded))
  ));

  // Once scope 1 is released too, the line leaves, and the team still remembers both releases.
  assert_eq!(sim.release_scopes(|&s| s == 1), 0);
  sim.send(Priority::Batch, 4);
  assert!(matches!(
    sim.refusal(4),
    Some(Refused::Displaced(Displacement::Released))
  ));
  end(&mut sim);
}

#[test]
fn road_f_triple_prime_refused_scope_is_remembered() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, Some(2), true)
    .address(2, 10, Some(1), false)
    .address(3, 10, Some(1), false);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));

  // Earlier scope 1 is refused as Superseded and remembered by the line.
  sim.send(Priority::Batch, 2);
  assert!(matches!(
    sim.refusal(2),
    Some(Refused::Displaced(Displacement::Superseded))
  ));

  // Releasing scope 2 leaves scope 1 in `seen`, so the line stays and still refuses scope 1!
  assert_eq!(sim.release_scopes(|&s| s == 2), 0);
  sim.send(Priority::Batch, 3);
  assert!(matches!(
    sim.refusal(3),
    Some(Refused::Displaced(Displacement::Superseded))
  ));
  end(&mut sim);
}

#[test]
fn road_f_quad_prime_released_latest_scope_opens_nothing() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, Some(1), true)
    .address(2, 10, Some(2), true)
    .address(3, 10, Some(2), false);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // See scope 1 and scope 2, then release scope 2 (the latest) while scope 1 keeps the line alive.
  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.release_scopes(|&s| s == 2), 0);

  // Late item under the released latest scope 2 must be refused as Released, opening nothing.
  sim.send(Priority::Batch, 3);
  assert!(matches!(
    sim.refusal(3),
    Some(Refused::Displaced(Displacement::Released))
  ));
  assert_eq!(sim.open_streams(), 0);
  end(&mut sim);
}

#[test]
fn road_g_permit_sent_after_last_item_reads_ended() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Reserve permit for item 1 (non-ending), then send ending item 2 and let it settle.
  sim.reserve(Priority::Batch, 1).expect("reserve 1");
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.outcome(2), Some(Ok(2)));

  // Sending held permit 1 after the last item settled must read Displaced(Ended).
  let err = sim
    .send_reserved(1)
    .expect_err("send after last item must be refused as Ended");
  assert!(matches!(
    err.refused(),
    Refused::Displaced(Displacement::Ended)
  ));
  end(&mut sim);
}

#[test]
fn road_j_next_stream_runs_when_earlier_leaves() {
  let mut draw = Draw::new(0x5eed_0001);
  let plan = Plan::standing(MemberKind::Thread, 2);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Exercise many ways an entry leaves a line (dropped never-started reserve behind a later
  // stream, ended stream, given-up stream, released scope) and verify the next stream runs!
  let mut next_id = 1u64;
  for key in 1u64..=12 {
    let kind = draw.below(4);
    match kind {
      0 => {
        // Stream 1 opens with a reserve that is dropped unsent (never started), while stream 2 is
        // already queued behind it (via a later scope or ending reserve)!
        let r1 = next_id;
        let i2 = next_id + 1;
        next_id += 2;
        sim.plan.set_address(r1, key, Some(1), true);
        sim.plan.set_address(i2, key, Some(1), true);
        sim.reserve(Priority::Batch, r1).expect("reserve r1");
        sim.send(Priority::Batch, i2);
        sim.drop_reserve(r1);
        sim.settle();
        assert_eq!(
          sim.outcome(i2),
          Some(Ok(i2)),
          "key {key}: stream behind dropped never-started reserve must run"
        );
      }
      1 => {
        // Non-ending reserve dropped unsent before any item is committed, then a new stream runs
        // on the same key.
        let r1 = next_id;
        let i2 = next_id + 1;
        next_id += 2;
        sim.plan.set_address(r1, key, Some(1), false);
        sim.plan.set_address(i2, key, Some(1), true);
        sim.reserve(Priority::Batch, r1).expect("reserve r1");
        sim.drop_reserve(r1);
        sim.send(Priority::Batch, i2);
        sim.settle();
        assert_eq!(
          sim.outcome(i2),
          Some(Ok(i2)),
          "key {key}: stream after never-started dropped reserve must run"
        );
      }
      2 => {
        // Unsealed never-started reserve followed by an ending item on the same stream, then a
        // second stream behind it, then drop the first reserve before sending anything on stream 1!
        let r1 = next_id;
        let r2 = next_id + 1;
        let i3 = next_id + 2;
        next_id += 3;
        sim.plan.set_address(r1, key, Some(1), false);
        sim.plan.set_address(r2, key, Some(1), true);
        sim.plan.set_address(i3, key, Some(1), true);
        sim.reserve(Priority::Batch, r1).expect("reserve r1");
        sim.reserve(Priority::Batch, r2).expect("reserve r2");
        sim.send(Priority::Batch, i3);
        sim.drop_reserve(r2);
        sim.drop_reserve(r1);
        sim.settle();
        assert_eq!(
          sim.outcome(i3),
          Some(Ok(i3)),
          "key {key}: stream behind never-started closing stream must run"
        );
      }
      _ => {
        // First stream (sealed) is given up before any item runs; the next stream then runs.
        let i1 = next_id;
        let i2 = next_id + 1;
        next_id += 2;
        sim.plan.set_address(i1, key, Some(1), true);
        sim.plan.set_address(i2, key, Some(1), true);
        sim.send(Priority::Batch, i1);
        assert!(sim.give_up(key, Some(1)));
        sim.send(Priority::Batch, i2);
        sim.settle();
        assert_eq!(
          sim.outcome(i1),
          Some(Err(Unanswered::Displaced(Displacement::GivenUp)))
        );
        assert_eq!(sim.outcome(i2), Some(Ok(i2)));
      }
    }
  }
  end(&mut sim);
}

fn run_road_k_ended_stream_lent_to_hung_member_promotes_at_fence(kind: MemberKind) {
  let g1 = Gate(1);
  let mut plan = Plan::standing(kind, 2)
    .address(1, 10, None, true)
    .address(2, 10, None, true)
    .acts(1, &[Act::Stall(g1)]);
  plan.stall_timeout = Duration::from_secs(3);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Stream 1 (sealed Last by item 1) stalls in m0's hands; stream 2 (item 2) waits behind it.
  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.outcome(2), None);

  // Fence and reclaim the hung member: stream 1 leaves and stream 2 is worked by the other member.
  sim.advance(Duration::from_secs(6));
  assert!(matches!(sim.outcome(1), Some(Err(Unanswered::Blamed(_)))));
  assert_eq!(sim.outcome(2), Some(Ok(2)));

  sim.open(g1);
  end(&mut sim);
}

#[test]
fn road_k_ended_stream_lent_to_hung_member_promotes_at_fence() {
  run_road_k_ended_stream_lent_to_hung_member_promotes_at_fence(MemberKind::Thread);
}

fn run_road_k_prime_pinned_stream_of_lost_member_promotes_at_fence(kind: MemberKind) {
  let g0 = Gate(10);
  let g1 = Gate(1);
  let mut plan = Plan::standing(kind, 2)
    .address(99, 30, None, true)
    .address(1, 10, None, false)
    .address(2, 20, None, true)
    .address(3, 10, None, true)
    .address(4, 10, None, true)
    .acts(99, &[Act::Stall(g0)])
    .acts(2, &[Act::Stall(g1)]);
  plan.stall_timeout = Duration::from_secs(3);
  let mut sim = Sim::<KeyedField<Pinned>>::keyed(plan);
  sim.launch();

  // Occupy one member on g0 so the OTHER member is guaranteed to take both key 10 and key 20.
  sim.send(Priority::Batch, 99);
  sim.settle();
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  let owner = sim.worker(1).expect("item 1 was worked");

  // Stall `owner` on key 20 (g1), then release the other member by opening g0.
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.claims(owner.index()).in_hand(), 1);
  sim.open(g0);
  sim.settle();
  assert_eq!(sim.outcome(99), Some(Ok(99)));

  // Queue ending item 3 on stream 1 (pinned to stalled `owner`) and stream 2 (item 4) behind it.
  sim.send(Priority::Batch, 3);
  sim.send(Priority::Batch, 4);
  sim.settle();
  assert_eq!(sim.outcome(4), None);

  // At `owner`'s fence, stream 1 (pinned to `owner`) leaves and stream 2 runs on the other member.
  sim.advance(Duration::from_secs(6));
  assert!(matches!(sim.outcome(2), Some(Err(Unanswered::Blamed(_)))));
  assert!(matches!(
    sim.outcome(3),
    Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
  ));
  assert_eq!(sim.outcome(4), Some(Ok(4)));
  assert_ne!(sim.worker(4).map(|m| m.index()), Some(owner.index()));

  sim.open(g1);
  end(&mut sim);
}

#[test]
fn road_k_prime_pinned_stream_of_lost_member_promotes_at_fence() {
  run_road_k_prime_pinned_stream_of_lost_member_promotes_at_fence(MemberKind::Thread);
}

fn run_road_k_double_prime_movable_released_stream_dropped_by_free_member(kind: MemberKind) {
  let g0 = Gate(10);
  let g1 = Gate(1);
  let plan = Plan::standing(kind, 2)
    .address(99, 30, None, true)
    .address(1, 10, Some(1), false)
    .address(2, 20, None, true)
    .address(3, 10, Some(2), true)
    .acts(99, &[Act::Stall(g0)])
    .acts(2, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Occupy one member on g0 so `owner` takes key 10 (scope 1) and then stalls on key 20 (g1).
  sim.send(Priority::Batch, 99);
  sim.settle();
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  let owner = sim.worker(1).expect("item 1 was worked");

  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.claims(owner.index()).in_hand(), 1);
  // Release the other member while `owner` stays stalled on g1.
  sim.open(g0);
  sim.settle();
  assert_eq!(sim.outcome(99), Some(Ok(99)));

  // Release scope 1 while `owner` is stuck on g1, then send key 10 scope 2.
  assert_eq!(sim.release_scopes(|&s| s == 1), 1);
  sim.send(Priority::Batch, 3);
  sim.settle();

  // The other (free) member dropped stream 1's movable state and worked stream 2 before g1 opened.
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  assert_ne!(sim.worker(3).map(|m| m.index()), Some(owner.index()));

  sim.open(g1);
  sim.settle();
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  end(&mut sim);
}

#[test]
fn road_k_double_prime_movable_released_stream_dropped_by_free_member() {
  run_road_k_double_prime_movable_released_stream_dropped_by_free_member(MemberKind::Thread);
}

#[test]
fn road_l_starved_members_ready_stream_is_handed_off() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  let m1 = MemberIndex::new(1);
  // Assign stream 1 to member 0.
  sim.hold(m1);
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  sim.release(m1);
  sim.settle();

  // Hold member 0 while it waits, then queue item 2 so member 0 is woken and not run.
  sim.hold(m0);
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.outcome(2), None);

  // Within two sample periods, member 0 is passed over and member 1 works item 2 on the same state.
  sim.advance(Duration::from_secs(2));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  assert_eq!(sim.worker(2).map(|m| m.index()), Some(m1));
  let s1 = sim.stream_of(1).expect("s1");
  let seen = sim.seen_by_stream(s1);
  assert_eq!(seen.len(), 2);
  assert_eq!(
    seen[0].2, seen[1].2,
    "handed-off stream must keep its state"
  );

  sim.release(m0);
  end(&mut sim);
}

#[test]
fn road_l_triple_prime_starved_members_idle_stream_is_handed_off() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, false)
    .address(2, 20, None, false)
    .address(3, 20, None, true)
    .address(4, 10, None, true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  let m1 = MemberIndex::new(1);
  // Assign both key 10 and key 20 to member 0; both return to idle rest.
  sim.hold(m1);
  sim.send(Priority::Batch, 1);
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  sim.release(m1);
  sim.settle();

  // Hold member 0, wake it with key 20 (leaving key 10 idle), and pass member 0 over.
  sim.hold(m0);
  sim.send(Priority::Batch, 3);
  sim.advance(Duration::from_secs(2));
  assert_eq!(sim.outcome(3), Some(Ok(3)));

  // Now key 10 gets its next item while member 0 is STILL held: key 10 must already have been
  // handed off so member 1 works item 4 immediately on key 10's own state.
  sim.send(Priority::Batch, 4);
  sim.settle();
  assert_eq!(sim.outcome(4), Some(Ok(4)));
  assert_eq!(sim.worker(4).map(|m| m.index()), Some(m1));
  let s1 = sim.stream_of(1).expect("s1");
  let seen = sim.seen_by_stream(s1);
  assert_eq!(seen.len(), 2);
  assert_eq!(
    seen[0].2, seen[1].2,
    "idle handed-off stream must keep its state"
  );

  sim.release(m0);
  end(&mut sim);
}

#[test]
fn road_l_prime_take_races_with_pass_over() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, false)
    .address(3, 10, None, true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  let m1 = MemberIndex::new(1);
  sim.hold(m1);
  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.release(m1);
  sim.settle();

  // Hold m0 and m1, wake m0 with item 2, and advance two sample periods so `pass_over` runs
  // and hands off m0's ready stream while both members are held; then release both beside item 3
  // so m0's woken take races directly with the handoff.
  sim.hold(m0);
  sim.hold(m1);
  sim.send(Priority::Batch, 2);
  sim.advance(SECOND);
  assert_eq!(sim.outcome(2), None);
  sim.advance(Duration::from_secs(2));
  let handed_off = sim.events().iter().any(|(_, event)| {
    matches!(
      event,
      Event::Reassigned(r)
        if r.member() == Member::new(m0, Generation::new(0))
          && r.handed_off() == 1
          && r.displaced() == 0
    )
  });
  assert!(
    handed_off,
    "pass_over must run and hand off m0's ready stream: {:?}",
    sim.events()
  );

  sim.release(m0);
  sim.release(m1);
  sim.send(Priority::Batch, 3);
  sim.settle();

  assert_eq!(sim.outcome(2), Some(Ok(2)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  let s1 = sim.stream_of(1).expect("s1");
  let seen = sim.seen_by_stream(s1);
  let ids: Vec<u64> = seen.iter().map(|&(id, ..)| id).collect();
  assert_eq!(ids, [1, 2, 3]);
  assert_eq!(seen[0].2, seen[1].2, "stream state stays whole across race");
  assert_eq!(seen[1].2, seen[2].2, "stream state stays whole across race");
  end(&mut sim);
}

#[test]
fn road_l_double_prime_pinned_stream_stays_with_its_member() {
  let mut plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, true);
  plan.stall_timeout = Duration::from_secs(5);
  let mut sim = Sim::<KeyedField<Pinned>>::keyed(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  let m1 = MemberIndex::new(1);
  sim.hold(m1);
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  sim.release(m1);
  sim.settle();

  // Hold m0, queue item 2 on pinned stream 1, and advance past two sample periods (pass-over).
  sim.hold(m0);
  sim.send(Priority::Batch, 2);
  sim.advance(Duration::from_secs(2));
  // Pinned stream MUST stay with m0 (not handed off to m1).
  assert_eq!(sim.outcome(2), None);

  // Once m0 is frozen/stalled past stall_timeout + 2 samples, m0 is fenced and reclaimed.
  sim.advance(Duration::from_secs(10));
  assert!(matches!(
    sim.outcome(2),
    Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
  ));

  sim.release(m0);
  end(&mut sim);
}

#[test]
fn road_m_two_streams_wake_two_idle_members() {
  let g1 = Gate(1);
  let g2 = Gate(2);
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, None, true)
    .address(2, 20, None, true)
    .acts(1, &[Act::Stall(g1)])
    .acts(2, &[Act::Stall(g2)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  let m1 = MemberIndex::new(1);
  sim.hold(m0);
  sim.hold(m1);

  // Two unassigned streams listed at once must wake BOTH idle members.
  sim.send(Priority::Batch, 1);
  sim.send(Priority::Batch, 2);
  assert_eq!(
    sim.woken().len(),
    2,
    "two streams must wake both idle members"
  );

  sim.release(m0);
  sim.release(m1);
  sim.settle();
  assert_eq!(sim.claims(m0).in_hand(), 1);
  assert_eq!(sim.claims(m1).in_hand(), 1);

  sim.open(g1);
  sim.open(g2);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  end(&mut sim);
}

#[test]
fn road_m_prime_starved_members_three_streams_go_to_three() {
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 4)
    .address(1, 10, None, false)
    .address(2, 20, None, false)
    .address(3, 30, None, false)
    .address(4, 10, None, true)
    .address(5, 20, None, true)
    .address(6, 30, None, true)
    .acts(4, &[Act::Stall(g1)])
    .acts(5, &[Act::Stall(g1)])
    .acts(6, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  let m0 = MemberIndex::new(0);
  let m1 = MemberIndex::new(1);
  let m2 = MemberIndex::new(2);
  let m3 = MemberIndex::new(3);
  // Assign all three streams to m0 while m1, m2, m3 are held.
  for m in [m1, m2, m3] {
    sim.hold(m);
  }
  for id in [1, 2, 3] {
    sim.send(Priority::Batch, id);
  }
  sim.settle();
  for m in [m1, m2, m3] {
    sim.release(m);
  }
  sim.settle();

  // Hold m0, queue one item on each of its three streams, and pass m0 over.
  sim.hold(m0);
  for id in [4, 5, 6] {
    sim.send(Priority::Batch, id);
  }
  sim.advance(Duration::from_secs(2));

  // All three ready streams must go to m1, m2, and m3 simultaneously.
  assert_eq!(sim.claims(m1).in_hand(), 1);
  assert_eq!(sim.claims(m2).in_hand(), 1);
  assert_eq!(sim.claims(m3).in_hand(), 1);

  sim.open(g1);
  sim.release(m0);
  sim.settle();
  for id in [4, 5, 6] {
    assert_eq!(sim.outcome(id), Some(Ok(id)));
  }
  end(&mut sim);
}

/// Resets the `at_the_count` thread-local hook on drop so panics never leak it across tests.
struct ResetCountHook;

impl Drop for ResetCountHook {
  fn drop(&mut self) {
    at_the_count(|| {});
  }
}

/// Asserts that `stream` (whose items are `items`) heard `Ended` exactly once, with a fate
/// matching `expected`, and after every output and mark of any item in `items`.
fn assert_ended_once_after_all(
  log: &[Logged],
  items: &[u64],
  check_fate: impl FnOnce(Fate) -> bool,
) {
  let mut last_activity = None;
  let mut ended_positions = Vec::new();
  for (idx, entry) in log.iter().enumerate() {
    match *entry {
      Logged::Sent(filing) | Logged::Mark(_, filing) if items.contains(&filing.origin) => {
        last_activity = Some(idx);
      }
      Logged::Ended(fate, filing) if items.contains(&filing.origin) => {
        ended_positions.push((idx, fate));
      }
      _ => {}
    }
  }
  assert_eq!(
    ended_positions.len(),
    1,
    "stream items {items:?} must hear Ended once: {ended_positions:?}"
  );
  let (ended_idx, fate) = ended_positions[0];
  assert!(
    check_fate(fate),
    "stream items {items:?} heard unexpected fate {fate:?}"
  );
  let last = last_activity.expect("stream must have at least one mark or output before Ended");
  assert!(
    ended_idx > last,
    "Ended at {ended_idx} must come after last output/mark at {last} for items {items:?}"
  );
}

pub(super) fn run_a_stream_given_up_is_told_once_after_its_last_output(kind: MemberKind) {
  // 1. Loss mid-stream (item 1 emits & answers, item 2 emits & panics while item 3 is queued).
  {
    let g1 = Gate(1);
    let plan = Plan::standing(kind, 2)
      .address(1, 10, None, false)
      .address(2, 10, None, false)
      .address(3, 10, None, true)
      .acts(1, &[Act::Emit])
      .acts(2, &[Act::Emit, Act::Stall(g1), Act::Panic]);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    sim.send(Priority::Batch, 2);
    sim.settle();
    sim.send(Priority::Batch, 3);
    sim.open(g1);
    sim.settle();
    let log = sim.log_entries();
    assert_ended_once_after_all(&log, &[1, 2, 3], |f| {
      matches!(f, Fate::GivenUp(OutcomeKind::Blamed))
    });
    end(&mut sim);
  }

  // 2. Refusal (item 2 withdrawn while item 3 is queued).
  {
    let g1 = Gate(2);
    let plan = Plan::standing(kind, 2)
      .address(1, 10, None, false)
      .address(2, 10, None, false)
      .address(3, 10, None, true)
      .acts(1, &[Act::Emit, Act::Stall(g1)])
      .let_go_before_send(2);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    sim.send(Priority::Batch, 2);
    sim.send(Priority::Batch, 3);
    sim.open(g1);
    sim.settle();
    let log = sim.log_entries();
    assert_ended_once_after_all(&log, &[1, 2, 3], |f| matches!(f, Fate::GivenUp(_)));
    end(&mut sim);
  }

  // 3. Release while stream is at rest with a queued item (catches r36-the-fate-counts-no-marks).
  {
    let plan = Plan::standing(kind, 2)
      .address(1, 10, Some(1), false)
      .address(2, 10, Some(1), false)
      .acts(1, &[Act::Emit]);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    let m0 = MemberIndex::new(0);
    let m1 = MemberIndex::new(1);
    sim.hold(m0);
    sim.hold(m1);
    sim.send(Priority::Batch, 2);
    assert_eq!(sim.release_scopes(|&s| s == 1), 1);
    sim.release(m0);
    sim.release(m1);
    sim.settle();
    let log = sim.log_entries();
    assert_ended_once_after_all(&log, &[1, 2], |f| {
      matches!(f, Fate::GivenUp(OutcomeKind::Displaced))
    });
    end(&mut sim);
  }

  // 4. Later scope while stream is at rest with a queued item.
  {
    let plan = Plan::standing(kind, 2)
      .address(1, 10, Some(1), false)
      .address(2, 10, Some(1), false)
      .address(3, 10, Some(2), true)
      .acts(1, &[Act::Emit]);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    let m0 = MemberIndex::new(0);
    let m1 = MemberIndex::new(1);
    sim.hold(m0);
    sim.hold(m1);
    sim.send(Priority::Batch, 2);
    sim.send(Priority::Batch, 3);
    sim.release(m0);
    sim.release(m1);
    sim.settle();
    let log = sim.log_entries();
    assert_ended_once_after_all(&log, &[1, 2], |f| {
      matches!(f, Fate::GivenUp(OutcomeKind::Displaced))
    });
    end(&mut sim);
  }

  // 5. Caller's give_up door while stream is at rest with a queued item.
  {
    let plan = Plan::standing(kind, 2)
      .address(1, 10, Some(1), false)
      .address(2, 10, Some(1), false)
      .acts(1, &[Act::Emit]);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    let m0 = MemberIndex::new(0);
    let m1 = MemberIndex::new(1);
    sim.hold(m0);
    sim.hold(m1);
    sim.send(Priority::Batch, 2);
    assert!(sim.give_up(10, Some(1)));
    sim.release(m0);
    sim.release(m1);
    sim.settle();
    let log = sim.log_entries();
    assert_ended_once_after_all(&log, &[1, 2], |f| {
      matches!(f, Fate::GivenUp(OutcomeKind::Displaced))
    });
    end(&mut sim);
  }

  // 6. Body's give_up_stream while item 3 is queued.
  {
    let g1 = Gate(6);
    let plan = Plan::standing(kind, 2)
      .address(1, 10, None, false)
      .address(2, 10, None, false)
      .address(3, 10, None, true)
      .acts(1, &[Act::Emit])
      .acts(2, &[Act::Emit, Act::Stall(g1), Act::GiveUpStream]);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    sim.send(Priority::Batch, 2);
    sim.settle();
    sim.send(Priority::Batch, 3);
    sim.open(g1);
    sim.settle();
    let log = sim.log_entries();
    assert_ended_once_after_all(&log, &[1, 2, 3], |f| {
      matches!(f, Fate::GivenUp(OutcomeKind::Displaced))
    });
    end(&mut sim);
  }
}

#[test]
fn a_stream_given_up_is_told_once_after_its_last_output() {
  run_a_stream_given_up_is_told_once_after_its_last_output(MemberKind::Thread);
}

/// Runs `door` against a resting keyed stream whose item 1 was answered and marked, verifying
/// that `counted_in`'s hold already sees one `Ended` in `late` and the log then records one
/// `ended`.
fn check_callers_door_owes_in_hold(
  setup: impl FnOnce(Plan) -> Plan,
  prepare: impl FnOnce(&mut Sim<KeyedField<Movable>>),
  door: impl FnOnce(&mut Sim<KeyedField<Movable>>),
  cleanup: impl FnOnce(&mut Sim<KeyedField<Movable>>),
) {
  let plan = setup(
    Plan::standing(MemberKind::Thread, 2)
      .address(1, 10, Some(1), false)
      .address(2, 10, Some(2), true),
  );
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  prepare(&mut sim);
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.late().waiting(), 0);
  let s1 = sim.stream_of(1).expect("stream 1");

  let seen = Rc::new(Cell::new(None));
  {
    let _reset = ResetCountHook;
    let late = Arc::clone(sim.late());
    let seen_hook = Rc::clone(&seen);
    at_the_count(move || {
      if seen_hook.get().is_none() {
        seen_hook.set(Some(late.waiting()));
      }
    });
    door(&mut sim);
  }
  assert_eq!(
    seen.get(),
    Some(1),
    "caller's door must owe the completed fate to late marks inside counted_in's hold"
  );
  cleanup(&mut sim);
  sim.settle();
  assert!(
    matches!(sim.ended_fate(s1), Some((Fate::GivenUp(_), _))),
    "log must have one ended for the closed stream"
  );
  end(&mut sim);
}

#[test]
fn every_callers_door_owes_its_fate_in_its_hold() {
  // 1. A later scope's reserve.
  check_callers_door_owes_in_hold(
    |p| p,
    |_| {},
    |sim| {
      sim
        .reserve(Priority::Batch, 2)
        .expect("later scope reserve");
    },
    |sim| {
      sim.drop_reserve(2);
    },
  );

  // 2. `give_up`.
  check_callers_door_owes_in_hold(
    |p| p,
    |_| {},
    |sim| {
      assert!(sim.give_up(10, Some(1)));
    },
    |_| {},
  );

  // 3. `release` (catches a-releases-fate-waits-for-its-after).
  check_callers_door_owes_in_hold(
    |p| p,
    |_| {},
    |sim| {
      assert_eq!(sim.release_scopes(|&s| s == 1), 1);
    },
    |_| {},
  );

  // 4. An ending reserve dropped behind the key's next stream.
  {
    let plan = Plan::standing(MemberKind::Thread, 2)
      .address(1, 10, Some(1), false)
      .address(2, 10, Some(1), true)
      .address(3, 10, Some(1), true);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();
    assert_eq!(sim.outcome(1), Some(Ok(1)));
    let s1 = sim.stream_of(1).expect("s1");
    sim.reserve(Priority::Batch, 2).expect("ending reserve 2");
    sim.reserve(Priority::Batch, 3).expect("next stream 3");
    assert_eq!(sim.late().waiting(), 0);

    let seen = Rc::new(Cell::new(None));
    {
      let _reset = ResetCountHook;
      let late = Arc::clone(sim.late());
      let seen_hook = Rc::clone(&seen);
      at_the_count(move || {
        if seen_hook.get().is_none() {
          seen_hook.set(Some(late.waiting()));
        }
      });
      sim.drop_reserve(2);
    }
    assert_eq!(
      seen.get(),
      Some(1),
      "dropped ending reserve behind next stream must owe fate in hold"
    );
    sim.drop_reserve(3);
    sim.settle();
    assert!(matches!(sim.ended_fate(s1), Some((Fate::GivenUp(_), _))));
    end(&mut sim);
  }

  // 5. A send whose fingerprint was blamed.
  {
    let plan = Plan::standing(MemberKind::Thread, 2)
      .address(99, 99, None, true)
      .acts(99, &[Act::Panic])
      .fingerprint(99, 7)
      .address(1, 10, Some(1), false)
      .address(2, 10, Some(1), false)
      .fingerprint(2, 7);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 99);
    sim.settle();
    assert!(matches!(sim.outcome(99), Some(Err(Unanswered::Blamed(_)))));
    sim.advance(SECOND);

    sim.send(Priority::Batch, 1);
    sim.settle();
    assert_eq!(sim.outcome(1), Some(Ok(1)));
    let s1 = sim.stream_of(1).expect("s1");
    sim.reserve(Priority::Batch, 2).expect("reserve blamed 2");
    assert_eq!(sim.late().waiting(), 0);

    let seen = Rc::new(Cell::new(None));
    {
      let _reset = ResetCountHook;
      let late = Arc::clone(sim.late());
      let seen_hook = Rc::clone(&seen);
      at_the_count(move || {
        if seen_hook.get().is_none() {
          seen_hook.set(Some(late.waiting()));
        }
      });
      let err = sim.send_reserved(2).expect_err("blamed send refused");
      assert!(matches!(err.refused(), Refused::Quarantined(_)));
    }
    assert_eq!(
      seen.get(),
      Some(1),
      "blamed send must owe fate in counted_in's hold"
    );
    sim.settle();
    assert!(matches!(sim.ended_fate(s1), Some((Fate::GivenUp(_), _))));
    end(&mut sim);
  }
}

pub(super) fn run_a_hole_in_a_stream_ends_it_given_up(kind: MemberKind) {
  let plan = Plan::standing(kind, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, true)
    .acts(1, &[Act::Fail]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  sim.send(Priority::Batch, 1);
  sim.send(Priority::Batch, 2);
  sim.settle();

  assert!(matches!(sim.outcome(1), Some(Err(Unanswered::Faulted(_)))));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  let s1 = sim.stream_of(1).expect("s1");
  assert_eq!(
    sim.ended_fate(s1).map(|(f, _)| f),
    Some(Fate::GivenUp(OutcomeKind::Faulted))
  );
  end(&mut sim);
}

#[test]
fn a_hole_in_a_stream_ends_it_given_up() {
  run_a_hole_in_a_stream_ends_it_given_up(MemberKind::Thread);
}

pub(super) fn run_the_last_item_given_up_ends_its_stream_given_up(kind: MemberKind) {
  let plan = Plan::standing(kind, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, true)
    .acts(2, &[Act::Forget])
    .address(3, 20, None, false)
    .address(4, 20, None, true)
    .acts(4, &[Act::Fail]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  sim.send(Priority::Batch, 1);
  sim.send(Priority::Batch, 2);
  sim.send(Priority::Batch, 3);
  sim.send(Priority::Batch, 4);
  sim.settle();

  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Err(Unanswered::Forgotten)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  assert!(matches!(sim.outcome(4), Some(Err(Unanswered::Faulted(_)))));
  let s1 = sim.stream_of(1).expect("s1");
  let s2 = sim.stream_of(3).expect("s2");
  assert_eq!(
    sim.ended_fate(s1).map(|(f, _)| f),
    Some(Fate::GivenUp(OutcomeKind::Forgotten))
  );
  assert_eq!(
    sim.ended_fate(s2).map(|(f, _)| f),
    Some(Fate::GivenUp(OutcomeKind::Faulted))
  );
  end(&mut sim);
}

#[test]
fn the_last_item_given_up_ends_its_stream_given_up() {
  run_the_last_item_given_up_ends_its_stream_given_up(MemberKind::Thread);
}

pub(super) fn run_a_stream_answered_to_its_end_is_whole(kind: MemberKind) {
  let plan = Plan::standing(kind, 2)
    .address(1, 10, None, false)
    .address(2, 10, None, true)
    .acts(1, &[Act::Emit])
    .acts(2, &[Act::Emit]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();
  sim.send(Priority::Batch, 1);
  sim.send(Priority::Batch, 2);
  sim.settle();

  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  let s1 = sim.stream_of(1).expect("s1");
  let (fate, filing) = sim.ended_fate(s1).expect("stream ended");
  assert_eq!(fate, Fate::Whole);
  assert_eq!(filing.origin, 2, "Whole must be filed under the last item");
  assert_eq!(filing.ordinal, 1);
  assert_eq!(
    sim.seen_by_stream(s1).last().map(|&(_, last, ..)| last),
    Some(true)
  );
  end(&mut sim);
}

#[test]
fn a_stream_answered_to_its_end_is_whole() {
  run_a_stream_answered_to_its_end_is_whole(MemberKind::Thread);
}

pub(super) fn run_a_body_gives_up_its_stream_and_keeps_its_state(kind: MemberKind) {
  let g1 = Gate(1);
  let plan = Plan::standing(kind, 1)
    .address(1, 10, None, false)
    .address(2, 10, None, false)
    .address(3, 10, None, true)
    .address(4, 20, None, true)
    .acts(1, &[Act::Stall(g1), Act::GiveUpStream]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.send(Priority::Batch, 2);
  sim.send(Priority::Batch, 3);
  sim.open(g1);
  sim.settle();

  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(
    sim.outcome(2),
    Some(Err(Unanswered::Displaced(Displacement::GivenUp)))
  );
  assert_eq!(
    sim.outcome(3),
    Some(Err(Unanswered::Displaced(Displacement::GivenUp)))
  );
  let s1 = sim.stream_of(1).expect("s1");
  assert_eq!(
    sim.ended_fate(s1).map(|(f, _)| f),
    Some(Fate::GivenUp(OutcomeKind::Displaced))
  );
  let seen = sim.seen_by_stream(s1);
  assert_eq!(seen.len(), 1);
  assert!(!seen[0].1, "nothing read is_last");
  assert!(
    !sim
      .events()
      .iter()
      .any(|(_, event)| matches!(event, Event::Lost(_))),
    "give_up_stream must count no member loss"
  );

  // The same generation serves on without rebuild.
  sim.send(Priority::Batch, 4);
  sim.settle();
  assert_eq!(sim.outcome(4), Some(Ok(4)));
  let w1 = sim.worker(1).expect("worker 1");
  let w4 = sim.worker(4).expect("worker 4");
  assert_eq!(w1, w4);
  assert!(w4.generation().is_first());
  end(&mut sim);
}

/// A stream keeps its order by itself, so an order between a keyed team and its downstream orders
/// nothing: whatever its window, the node below is told what it is told with none, call by call.
#[test]
fn keyed_team_a_reorder_is_its_inner_downstream() {
  for kind in [MemberKind::Thread, MemberKind::Task] {
    let told = |window: Option<usize>| {
      // Two streams of one lane, each of which counts its items from 0. The first one's first item
      // stands still behind its output, while the other stream is answered to its end.
      let gate = Gate(1);
      let mut plan = Plan::standing(kind, 2)
        .address(1, 10, None, false)
        .address(2, 20, None, false)
        .address(3, 10, None, true)
        .address(4, 20, None, true)
        .acts(1, &[Act::Emit, Act::Stall(gate)]);
      for id in 2..=4 {
        plan = plan.acts(id, &[Act::Emit]);
      }
      if let Some(window) = window {
        plan = plan.ordered(window);
      }
      let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
      sim.launch();
      for id in 1..=4 {
        sim.send(Priority::Batch, id);
      }
      sim.settle();
      assert_eq!(sim.outcome(1), None, "{kind:?}, {window:?}");
      assert_eq!(sim.outcome(4), Some(Ok(4)), "{kind:?}, {window:?}");
      sim.open(gate);
      sim.settle();
      assert_eq!(sim.outcome(3), Some(Ok(3)), "{kind:?}, {window:?}");
      end(&mut sim);
      sim.calls_below()
    };
    let plain = told(None);
    assert!(!plain.is_empty());
    for window in [1, 2] {
      assert_eq!(told(Some(window)), plain, "{kind:?}, a window of {window}");
    }
  }
}

#[test]
fn a_body_gives_up_its_stream_and_keeps_its_state() {
  run_a_body_gives_up_its_stream_and_keeps_its_state(MemberKind::Thread);
}

pub(super) fn run_a_body_that_gives_up_on_the_last_item_ends_no_stream_whole(kind: MemberKind) {
  for acts in [
    [Act::AnswerNow, Act::GiveUpStream],
    [Act::GiveUpStream, Act::AnswerNow],
  ] {
    let plan = Plan::standing(kind, 1)
      .address(1, 10, None, true)
      .acts(1, &acts);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.send(Priority::Batch, 1);
    sim.settle();

    assert_eq!(sim.outcome(1), Some(Ok(1)));
    let s1 = sim.stream_of(1).expect("s1");
    assert_eq!(
      sim.ended_fate(s1).map(|(f, _)| f),
      Some(Fate::GivenUp(OutcomeKind::Displaced)),
      "giving up on the last item ({acts:?}) must never end Whole"
    );
    end(&mut sim);
  }
}

#[test]
fn a_body_that_gives_up_on_the_last_item_ends_no_stream_whole() {
  run_a_body_that_gives_up_on_the_last_item_ends_no_stream_whole(MemberKind::Thread);
}

pub(super) fn run_a_loss_mid_stream_then_a_later_scope_starts_fresh(kind: MemberKind) {
  let plan = Plan::standing(kind, 2)
    .address(1, 10, Some(1), false)
    .address(2, 10, Some(1), false)
    .address(3, 10, Some(2), true)
    .acts(2, &[Act::Panic]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  let s1 = sim.stream_of(1).expect("s1");

  sim.send(Priority::Batch, 2);
  sim.settle();
  assert!(matches!(sim.outcome(2), Some(Err(Unanswered::Blamed(_)))));
  assert_eq!(
    sim.ended_fate(s1).map(|(f, _)| f),
    Some(Fate::GivenUp(OutcomeKind::Blamed))
  );
  assert_eq!(sim.table().readings().tombstones, 1);

  // Later scope's first item removes the tombstone and runs on a fresh state.
  sim.send(Priority::Batch, 3);
  sim.settle();
  assert_eq!(sim.table().readings().tombstones, 0);
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  let s2 = sim.stream_of(3).expect("s2");
  assert_ne!(s1, s2);
  assert_ne!(sim.seen_by_stream(s1)[0].2, sim.seen_by_stream(s2)[0].2);
  assert_eq!(sim.ended_fate(s2).map(|(f, _)| f), Some(Fate::Whole));
  end(&mut sim);
}

#[test]
fn a_loss_mid_stream_then_a_later_scope_starts_fresh() {
  run_a_loss_mid_stream_then_a_later_scope_starts_fresh(MemberKind::Thread);
}

pub(super) fn run_a_later_scope_interrupts_the_earlier_stream(kind: MemberKind) {
  let g1 = Gate(1);
  let plan = Plan::standing(kind, 2)
    .address(1, 10, Some(1), false)
    .address(2, 10, Some(1), false)
    .address(3, 10, Some(2), true)
    .acts(1, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.send(Priority::Batch, 2);
  sim.send(Priority::Batch, 3);
  sim.settle();

  // Queued item 2 reads Superseded at once; item 1 still runs; item 3 waits behind it.
  assert_eq!(
    sim.outcome(2),
    Some(Err(Unanswered::Displaced(Displacement::Superseded)))
  );
  assert_eq!(sim.outcome(1), None);
  assert_eq!(sim.outcome(3), None);
  let s1 = sim.stream_of(1).expect("s1");
  let s2 = sim.stream_of(3).expect("s2");
  assert!(sim.seen_by_stream(s2).is_empty());

  sim.open(g1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  assert_ne!(sim.seen_by_stream(s1)[0].2, sim.seen_by_stream(s2)[0].2);
  end(&mut sim);
}

#[test]
fn a_later_scope_interrupts_the_earlier_stream() {
  run_a_later_scope_interrupts_the_earlier_stream(MemberKind::Thread);
}

pub(super) fn run_a_later_scope_waits_for_a_stream_that_is_ending(kind: MemberKind) {
  let g1 = Gate(1);
  let plan = Plan::standing(kind, 2)
    .address(1, 10, Some(1), false)
    .address(2, 10, Some(1), true)
    .address(3, 10, Some(2), true)
    .acts(1, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.send(Priority::Batch, 2);
  sim.send(Priority::Batch, 3);
  sim.settle();

  // Earlier stream is sealed Last: item 2 is NOT superseded, and item 3 waits.
  assert_eq!(sim.outcome(2), None);
  assert_eq!(sim.outcome(3), None);

  sim.open(g1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  let s1 = sim.stream_of(1).expect("s1");
  let s2 = sim.stream_of(3).expect("s2");
  assert_eq!(sim.ended_fate(s1).map(|(f, _)| f), Some(Fate::Whole));
  assert_eq!(sim.ended_fate(s2).map(|(f, _)| f), Some(Fate::Whole));
  assert_ne!(sim.seen_by_stream(s1)[0].2, sim.seen_by_stream(s2)[0].2);

  // Item 3's Begun came strictly after stream 1's Ended.
  let log = sim.log_entries();
  let s1_ended = log
    .iter()
    .position(|e| matches!(e, Logged::Ended(Fate::Whole, f) if f.origin == 2))
    .expect("stream 1 Whole ended");
  let i3_begun = log
    .iter()
    .position(|e| matches!(e, Logged::Mark(Mark::Begun, f) if f.origin == 3))
    .expect("item 3 Begun");
  assert!(
    i3_begun > s1_ended,
    "later scope's first item ({i3_begun}) must begin after ending stream's Ended ({s1_ended})"
  );
  end(&mut sim);
}

#[test]
fn a_later_scope_waits_for_a_stream_that_is_ending() {
  run_a_later_scope_waits_for_a_stream_that_is_ending(MemberKind::Thread);
}

pub(super) fn run_a_keyed_members_work_ends_with_its_teams(kind: MemberKind) {
  // Subcase 1: graceful stop; m1 has nothing when its turn ends under closing, stays, and the
  // next stream waiting behind m0 is served.
  {
    let g0 = Gate(10);
    let g1 = Gate(1);
    let plan = Plan::standing(kind, 2)
      .address(99, 20, None, true)
      .address(1, 10, None, true)
      .address(2, 10, None, true)
      .acts(99, &[Act::Stall(g0)])
      .acts(1, &[Act::Stall(g1)]);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();

    sim.send(Priority::Batch, 99);
    sim.send(Priority::Batch, 1);
    sim.settle();
    // Queue stream 2 behind stream 1 while both members are in turns.
    sim.send(Priority::Batch, 2);

    // Begin graceful stop: lists enter closing (not ended, since streams 1 and 2 are busy).
    sim.end_input();
    sim.advance(SECOND);
    // Open g0 so the idle member looks under closing: it must stay waiting, not exit!
    sim.open(g0);
    sim.settle();
    assert_eq!(sim.outcome(99), Some(Ok(99)));
    assert_eq!(sim.outcome(2), None);

    sim.open(g1);
    sim.advance(Duration::from_secs(2));
    assert_eq!(sim.outcome(1), Some(Ok(1)));
    assert_eq!(sim.outcome(2), Some(Ok(2)));
    sim.finished();
  }

  // Subcase 2: with m0 lost in the graceful stop, m1 (which stayed after looking under closing)
  // serves the promoted next stream (catches a-look-ends-once-the-lists-are-closing).
  {
    let g0 = Gate(20);
    let g1 = Gate(2);
    let plan = Plan::standing(kind, 2)
      .address(99, 20, None, true)
      .address(1, 10, None, true)
      .address(2, 10, None, true)
      .acts(99, &[Act::Stall(g0)])
      .acts(1, &[Act::Stall(g1), Act::Panic]);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();

    sim.send(Priority::Batch, 99);
    sim.send(Priority::Batch, 1);
    sim.settle();
    sim.send(Priority::Batch, 2);

    sim.end_input();
    sim.advance(SECOND);
    // Free the other member so it executes `Lists::look` while `board.closing == true`.
    sim.open(g0);
    sim.settle();
    assert_eq!(sim.outcome(99), Some(Ok(99)));
    let survivor = sim.worker(99).expect("survivor worked 99");

    // Lose the member holding stream 1: stream 2 is promoted and served by the survivor.
    sim.open(g1);
    sim.advance(Duration::from_secs(2));
    assert!(matches!(sim.outcome(1), Some(Err(Unanswered::Blamed(_)))));
    assert_eq!(sim.outcome(2), Some(Ok(2)));
    assert_eq!(sim.worker(2).map(|m| m.index()), Some(survivor.index()));
    sim.finished();
  }
}

#[test]
fn a_keyed_members_work_ends_with_its_teams() {
  run_a_keyed_members_work_ends_with_its_teams(MemberKind::Thread);
}

pub(super) fn run_a_member_lost_in_a_graceful_stop_leaves_its_streams_to_others(kind: MemberKind) {
  let g0 = Gate(10);
  let g1 = Gate(1);
  let plan = Plan::standing(kind, 2)
    .address(99, 30, None, true)
    .address(1, 10, None, false)
    .address(2, 20, None, false)
    .address(3, 10, None, true)
    .address(4, 20, None, true)
    .acts(99, &[Act::Stall(g0)])
    .acts(3, &[Act::Stall(g1), Act::Panic]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Occupy one member on g0 so `owner` takes both key 10 and key 20.
  sim.send(Priority::Batch, 99);
  sim.settle();
  sim.send(Priority::Batch, 1);
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  let owner = sim.worker(1).expect("owner");
  assert_eq!(sim.worker(2), Some(owner));

  // Stall `owner` on key 10 item 3, then free the other member by opening g0.
  sim.send(Priority::Batch, 3);
  sim.settle();
  sim.open(g0);
  sim.settle();
  let other = sim.worker(99).expect("other");
  assert_ne!(other.index(), owner.index());

  // Queue item 4 on key 20 (owned by `owner`) and start graceful stop.
  sim.send(Priority::Batch, 4);
  sim.end_input();
  sim.advance(SECOND);
  assert_eq!(sim.outcome(4), None);

  // `owner` panics during graceful stop; key 20 is handed off and answered by `other`.
  sim.open(g1);
  sim.advance(Duration::from_secs(2));
  assert!(matches!(sim.outcome(3), Some(Err(Unanswered::Blamed(_)))));
  assert_eq!(sim.outcome(4), Some(Ok(4)));
  assert_eq!(sim.worker(4).map(|m| m.index()), Some(other.index()));
  sim.finished();
}

#[test]
fn a_member_lost_in_a_graceful_stop_leaves_its_streams_to_others() {
  run_a_member_lost_in_a_graceful_stop_leaves_its_streams_to_others(MemberKind::Thread);
}

pub(super) fn run_a_late_check_in_after_a_sweep(kind: MemberKind) {
  let g1 = Gate(1);
  let plan = Plan::standing(kind, 1)
    .address(1, 10, None, false)
    .address(2, 10, None, false)
    .acts(1, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Member 0 enters item 1's call and creates stream 1's state.
  sim.send(Priority::Batch, 1);
  sim.settle();
  // Hold a permit on stream 1 so its Entry stays alive past the sweep (needed to detect
  // r10-a-late-check-in-reads-no-close where check_in puts the state back into the closed Entry).
  sim.reserve(Priority::Batch, 2).expect("hold stream handle");
  assert!(sim.trace_drops().is_empty());

  // Abort with short grace that expires inside item 1's call -> sweep runs while state is out.
  sim.stop(Stopping::Aborting, Some(Duration::from_secs(2)));
  sim.advance(Duration::from_secs(5));
  assert!(sim.is_done());
  assert!(
    sim.trace_drops().is_empty(),
    "state is out with the stalled member during the sweep"
  );

  // Open g1 so the late member returns and checks in against the closed stream.
  sim.open(g1);
  sim.settle();
  let drops = sim.trace_drops();
  assert_eq!(
    drops.len(),
    1,
    "late check-in against a swept stream must drop its state at once"
  );
  assert_eq!(drops[0].maker.index(), MemberIndex::new(0));

  // Dropping the held permit after late check-in must not drop the state a second time.
  sim.drop_reserve(2);
  assert_eq!(sim.trace_drops().len(), 1);
  sim.finished();
}

#[test]
fn a_late_check_in_after_a_sweep() {
  run_a_late_check_in_after_a_sweep(MemberKind::Thread);
}

pub(super) fn run_a_pinned_streams_end_waits_for_its_members_turn(kind: MemberKind) {
  // Half 1: while pinned member is in another stream's turn on g1, key 10's next stream waits
  // until g1 opens (catches k14-a-pinned-streams-end-waits-for-nobody).
  {
    let g0 = Gate(10);
    let g1 = Gate(1);
    let plan = Plan::standing(kind, 2)
      .address(99, 30, None, true)
      .address(1, 10, Some(1), false)
      .address(2, 20, None, true)
      .address(3, 10, Some(2), true)
      .acts(99, &[Act::Stall(g0)])
      .acts(2, &[Act::Stall(g1)]);
    let mut sim = Sim::<KeyedField<Pinned>>::keyed(plan);
    sim.launch();

    sim.send(Priority::Batch, 99);
    sim.settle();
    sim.send(Priority::Batch, 1);
    sim.settle();
    assert_eq!(sim.outcome(1), Some(Ok(1)));
    let owner = sim.worker(1).expect("owner");

    // Stall `owner` on key 20, then free the other member.
    sim.send(Priority::Batch, 2);
    sim.settle();
    assert_eq!(sim.claims(owner.index()).in_hand(), 1);
    sim.open(g0);
    sim.settle();
    assert_eq!(sim.outcome(99), Some(Ok(99)));

    // Release scope 1 and send key 10 scope 2 while `owner` is still on g1.
    assert_eq!(sim.release_scopes(|&s| s == 1), 1);
    sim.send(Priority::Batch, 3);
    sim.settle();
    assert_eq!(
      sim.outcome(3),
      None,
      "pinned stream's next stream must not run before its owner finishes its turn"
    );

    // Open g1: `owner` finishes item 2, drops stream 1's shelf state, and stream 2 runs.
    sim.open(g1);
    sim.settle();
    assert_eq!(sim.outcome(2), Some(Ok(2)));
    assert_eq!(sim.outcome(3), Some(Ok(3)));
    end(&mut sim);
  }

  // Half 2: with `owner` lost on g1, stream 1 leaves at the fence and stream 2 runs at once.
  {
    let g0 = Gate(20);
    let g1 = Gate(2);
    let mut plan = Plan::standing(kind, 2)
      .address(99, 30, None, true)
      .address(1, 10, Some(1), false)
      .address(2, 20, None, true)
      .address(3, 10, Some(2), true)
      .acts(99, &[Act::Stall(g0)])
      .acts(2, &[Act::Stall(g1)]);
    plan.stall_timeout = Duration::from_secs(3);
    let mut sim = Sim::<KeyedField<Pinned>>::keyed(plan);
    sim.launch();

    sim.send(Priority::Batch, 99);
    sim.settle();
    sim.send(Priority::Batch, 1);
    sim.settle();
    let owner = sim.worker(1).expect("owner");

    sim.send(Priority::Batch, 2);
    sim.settle();
    sim.open(g0);
    sim.settle();
    assert_eq!(sim.outcome(99), Some(Ok(99)));

    assert_eq!(sim.release_scopes(|&s| s == 1), 1);
    sim.send(Priority::Batch, 3);
    sim.settle();
    assert_eq!(sim.outcome(3), None);

    // Fence `owner`: stream 1 leaves at once and the other member works item 3.
    sim.advance(Duration::from_secs(6));
    assert!(matches!(sim.outcome(2), Some(Err(Unanswered::Blamed(_)))));
    assert_eq!(sim.outcome(3), Some(Ok(3)));
    assert_ne!(sim.worker(3).map(|m| m.index()), Some(owner.index()));
    sim.open(g1);
    end(&mut sim);
  }
}

#[test]
fn a_pinned_streams_end_waits_for_its_members_turn() {
  run_a_pinned_streams_end_waits_for_its_members_turn(MemberKind::Thread);
}

pub(super) fn run_a_streams_state_that_hangs_in_its_drop_is_fenced(kind: MemberKind) {
  let g1 = Gate(1);
  let mut plan = Plan::standing(kind, 2)
    .address(1, 10, Some(1), false)
    .address(2, 10, Some(2), true)
    .stream_drop(10, DropAct::Stall(g1));
  plan.stall_timeout = Duration::from_secs(3);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Stream 1 creates a movable state whose Drop hangs on g1, then rests in its entry.
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));

  // Release scope 1 (schedules state drop via `Took::State` under `Working`) and queue stream 2.
  assert_eq!(sim.release_scopes(|&s| s == 1), 1);
  sim.send(Priority::Batch, 2);
  sim.settle();
  // One member is now stalled dropping stream 1's state; stream 2 waits behind it.
  assert_eq!(sim.outcome(2), None);

  // Advance past stall_timeout: the member dropping stream 1's state is fenced (under Working),
  // nobody is blamed, and the other member works stream 2 (catches a-state-goes-under-idle).
  sim.advance(Duration::from_secs(6));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  assert!(!matches!(sim.outcome(1), Some(Err(Unanswered::Blamed(_)))));
  assert!(!matches!(sim.outcome(2), Some(Err(Unanswered::Blamed(_)))));
  sim.open(g1);
  end(&mut sim);
}

#[test]
fn a_streams_state_that_hangs_in_its_drop_is_fenced() {
  run_a_streams_state_that_hangs_in_its_drop_is_fenced(MemberKind::Thread);
}

#[test]
fn a_keyed_team_bounds_what_it_queues() {
  const CAP: usize = 4;
  let plan = Plan::standing(MemberKind::Thread, 2).max_streams(Some(CAP));
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  let mut draw = Draw::new(0x5EED_CAFE);
  let mut saw_capped = 0_usize;

  for (step, id) in (0..80).zip(1_u64..) {
    let key = u64::try_from(draw.below(16)).unwrap() + 1;
    let scope = match draw.below(4) {
      0 => None,
      s => Some(u64::try_from(s).unwrap()),
    };
    let ends = draw.below(3) == 0;
    sim.plan.set_address(id, key, scope, ends);

    let before_calls = sim.table().opener_calls();
    sim.send(Priority::Batch, id);
    assert!(
      sim.open_streams() <= CAP,
      "step {step}: open streams ({}) exceeded max_streams ({CAP})",
      sim.open_streams()
    );
    if matches!(
      sim.refusal(id),
      Some(Refused::Displaced(Displacement::Capped))
    ) {
      saw_capped += 1;
      assert_eq!(
        sim.table().opener_calls(),
        before_calls,
        "step {step}: capped lookup must not invoke the stream opener"
      );
    }

    match draw.below(5) {
      0 => {
        let _ = sim.give_up(key, scope);
      }
      1 => {
        let target = u64::try_from(draw.below(3)).unwrap() + 1;
        let _ = sim.release_scopes(|&s| s == target);
      }
      2 => {
        sim.settle();
      }
      _ => {}
    }
    assert!(
      sim.open_streams() <= CAP,
      "step {step} post-act: open streams ({}) exceeded max_streams ({CAP})",
      sim.open_streams()
    );
  }
  assert!(saw_capped > 0, "random workload must exercise the cap");
  sim.settle();
  assert!(sim.open_streams() <= CAP);
  end(&mut sim);
}

const STALL: u64 = 5;
const LAST_TICK: u64 = 60;
const NANOS: u64 = 1_000_000_000;

const fn at(seconds: u64) -> Moment {
  Moment::from_nanos(seconds * NANOS)
}

const KEYED_DRAWN_ACTS: [&[Act]; 10] = [
  &[],
  &[Act::Emit],
  &[Act::Emit, Act::Panic],
  &[Act::Panic],
  &[Act::Forget],
  &[Act::Fail],
  &[Act::Lose],
  &[Act::GiveUpStream],
  &[Act::Emit, Act::GiveUpStream],
  &[Act::Stall(Gate(u32::MAX))],
];

#[derive(Debug, Clone)]
struct DrawnKeyedItem {
  period: u64,
  lane: Priority,
  key: u64,
  scope: Option<u64>,
  ends: bool,
  drop_reserve: bool,
  acts: usize,
  let_go: bool,
  fingerprint: u8,
}

#[derive(Debug, Clone, Copy)]
enum DrawnExtra {
  GiveUp {
    period: u64,
    key: u64,
    scope: Option<u64>,
  },
  Release {
    period: u64,
    scope: u64,
  },
}

#[derive(Debug, Clone, Copy)]
enum DrawnEnd {
  Input,
  Abort { period: u64, grace: u64 },
}

#[derive(Debug, Clone)]
struct DrawnKeyed {
  pinned: bool,
  width: usize,
  depth: usize,
  max_streams: Option<usize>,
  room: usize,
  items: Vec<DrawnKeyedItem>,
  extras: Vec<DrawnExtra>,
  end: DrawnEnd,
  seed: u64,
}

fn drawn_keyed_item(stall: bool) -> impl Strategy<Value = DrawnKeyedItem> {
  let acts = if stall {
    KEYED_DRAWN_ACTS.len()
  } else {
    KEYED_DRAWN_ACTS.len() - 1
  };
  (
    1..=6_u64,
    any::<bool>(),
    1..=4_u64,
    0..=3_u64,
    any::<bool>(),
    0..5_u8,
    0..acts,
    any::<bool>(),
    0..3_u8,
  )
    .prop_map(
      |(period, batch, key, scope, ends, drop_draw, acts, let_go, fingerprint)| DrawnKeyedItem {
        period,
        lane: if batch {
          Priority::Batch
        } else {
          Priority::Interactive
        },
        key,
        scope: (scope > 0).then_some(scope),
        ends,
        drop_reserve: drop_draw == 0,
        acts,
        let_go,
        fingerprint,
      },
    )
}

fn drawn_extra() -> impl Strategy<Value = DrawnExtra> {
  prop_oneof![
    (1..=7_u64, 1..=4_u64, 0..=3_u64).prop_map(|(period, key, scope)| DrawnExtra::GiveUp {
      period,
      key,
      scope: (scope > 0).then_some(scope),
    }),
    (1..=7_u64, 1..=3_u64).prop_map(|(period, scope)| DrawnExtra::Release { period, scope }),
  ]
}

fn drawn_keyed(stall: bool, abort: bool) -> impl Strategy<Value = DrawnKeyed> {
  let end = if abort {
    prop_oneof![
      Just(DrawnEnd::Input),
      (2..=8_u64, 0..=2_u64).prop_map(|(period, grace)| DrawnEnd::Abort { period, grace }),
    ]
    .boxed()
  } else {
    Just(DrawnEnd::Input).boxed()
  };
  (
    any::<bool>(),
    1..=3_usize,
    1..=3_usize,
    0..=4_usize,
    1..=2_usize,
    proptest::collection::vec(drawn_keyed_item(stall), 0..=12),
    proptest::collection::vec(drawn_extra(), 0..=4),
    end,
    any::<u64>(),
  )
    .prop_map(
      |(pinned, width, depth, max_streams, room, items, extras, end, seed)| DrawnKeyed {
        pinned,
        width,
        depth,
        max_streams: (max_streams > 0).then_some(max_streams),
        room,
        items,
        extras,
        end,
        seed,
      },
    )
}

fn build_drawn_keyed(
  drawn: &DrawnKeyed,
  kind: MemberKind,
  freeze: Option<(MemberIndex, u64)>,
) -> (Plan, Script) {
  let mut plan = Plan::standing(kind, drawn.width)
    .depth(drawn.depth)
    .max_streams(drawn.max_streams)
    .room(drawn.room);
  plan.stall_timeout = Duration::from_secs(STALL);
  plan.restart_limit = 3;

  let mut acts: Vec<(Moment, Timed)> = (1..=LAST_TICK)
    .map(|period| (at(period), Timed::Drain))
    .collect();
  for (id, item) in (1_u64..).zip(&drawn.items) {
    plan = plan.address(id, item.key, item.scope, item.ends);
    plan = plan.acts(id, KEYED_DRAWN_ACTS[item.acts]);
    if item.fingerprint > 0 {
      plan = plan.fingerprint(id, item.fingerprint);
    }
    if item.let_go {
      plan = plan.let_go_before_send(id);
    }
    if item.drop_reserve {
      acts.push((at(item.period), Timed::Reserve(item.lane, id)));
      let drop_at = (item.period + 1).min(7);
      acts.push((at(drop_at), Timed::DropHeld(id)));
    } else {
      acts.push((at(item.period), Timed::Send(item.lane, id)));
    }
  }
  for &extra in &drawn.extras {
    match extra {
      DrawnExtra::GiveUp { period, key, scope } => {
        acts.push((at(period), Timed::GiveUp(key, scope)));
      }
      DrawnExtra::Release { period, scope } => {
        acts.push((at(period), Timed::ReleaseScope(scope)));
      }
    }
  }
  match drawn.end {
    DrawnEnd::Input => {
      if freeze.is_none() {
        acts.push((at(8), Timed::EndInput));
      }
    }
    DrawnEnd::Abort { period, grace } => {
      acts.push((at(period), Timed::Abort(Duration::from_secs(grace))));
    }
  }
  acts.sort_by_key(|&(moment, _)| moment);
  let script = Script {
    acts,
    steps: 25_000,
    freeze,
  };
  (plan, script)
}

fn run_drawn_keyed(
  drawn: &DrawnKeyed,
  kind: MemberKind,
  freeze: Option<(MemberIndex, u64)>,
) -> bool {
  let (plan, script) = build_drawn_keyed(drawn, kind, freeze);
  let label = format!("{kind:?}, {drawn:?}, frozen {freeze:?}");
  if drawn.pinned {
    let sim = Sim::<KeyedField<Pinned>>::run_keyed(plan, script, drawn.seed, &label);
    !sim.frozen_moments().is_empty()
  } else {
    let sim = Sim::<KeyedField<Movable>>::run_keyed(plan, script, drawn.seed, &label);
    !sim.frozen_moments().is_empty()
  }
}

fn drawn_keyed_freeze_point(
  drawn: &DrawnKeyed,
  kind: MemberKind,
  member: u32,
  pick: usize,
) -> (MemberIndex, u64) {
  let width = u32::try_from(drawn.width).expect("width fits in u32");
  let (plan, script) = build_drawn_keyed(drawn, kind, None);
  let label = format!("{kind:?}, {drawn:?}, traced");
  if drawn.pinned {
    let traced = Sim::<KeyedField<Pinned>>::run_keyed_traced(plan, script, drawn.seed, &label);
    for offset in 0..width {
      let target = MemberIndex::new((member + offset) % width);
      let counts = landings(traced.places(target));
      if !counts.is_empty() {
        return (target, counts[pick % counts.len()]);
      }
    }
  } else {
    let traced = Sim::<KeyedField<Movable>>::run_keyed_traced(plan, script, drawn.seed, &label);
    for offset in 0..width {
      let target = MemberIndex::new((member + offset) % width);
      let counts = landings(traced.places(target));
      if !counts.is_empty() {
        return (target, counts[pick % counts.len()]);
      }
    }
  }
  (MemberIndex::new(member % width), 1)
}

fn check_keyed_random_freezes(kind: MemberKind) {
  let mut runner = TestRunner::new(keyed_properties());
  let froze = Cell::new(0_usize);
  let total = Cell::new(0_usize);
  let strategy = (drawn_keyed(false, false), 0..3_u32, any::<usize>());
  runner
    .run(&strategy, |(drawn, member, pick)| {
      total.set(total.get() + 1);
      let target = drawn_keyed_freeze_point(&drawn, kind, member, pick);
      if run_drawn_keyed(&drawn, kind, Some(target)) {
        froze.set(froze.get() + 1);
      }
      Ok(())
    })
    .expect("keyed random freeze schedule holds");
  let (froze, total) = (froze.get(), total.get());
  assert!(
    froze > 0,
    "{kind:?}: at least one random-freeze run must freeze (0 of {total} froze)"
  );
  assert!(
    froze * 2 >= total,
    "{kind:?}: most random-freeze runs must freeze ({froze} of {total} froze)"
  );
}

/// A drawn run, and the graceful stop that ends it. Its items share two keys, so that more of its
/// streams wait behind another.
fn drawn_keyed_stop() -> impl Strategy<Value = (DrawnKeyed, DrawnStop)> {
  (drawn_keyed(true, false), drawn_stop()).prop_map(|(mut drawn, stop)| {
    for item in &mut drawn.items {
      item.key = 1 + item.key % 2;
    }
    (drawn, stop)
  })
}

fn run_drawn_keyed_stop(drawn: &DrawnKeyed, stop: &DrawnStop, kind: MemberKind) {
  let (plan, script) = build_drawn_keyed(drawn, kind, None);
  let script = script.stopped(stop);
  let label = format!("{kind:?}, {drawn:?}, {stop:?}");
  if drawn.pinned {
    let _ = Sim::<KeyedField<Pinned>>::run_keyed(plan, script, drawn.seed, &label);
  } else {
    let _ = Sim::<KeyedField<Movable>>::run_keyed(plan, script, drawn.seed, &label);
  }
}

fn keyed_reference(kind: MemberKind) -> (Plan, Script) {
  let mut plan = Plan::standing(kind, 3)
    .depth(2)
    .max_streams(Some(3))
    .room(1)
    .address(1, 1, Some(1), false)
    .address(2, 1, Some(1), true)
    .address(3, 2, Some(1), false)
    .address(4, 2, Some(1), true)
    .address(5, 2, Some(2), true)
    .address(6, 3, Some(1), false)
    .address(7, 3, Some(1), true)
    .address(8, 1, Some(2), true)
    .acts(1, &[Act::Emit])
    .acts(2, &[Act::Emit])
    .acts(3, &[Act::Emit, Act::Panic])
    .acts(4, &[Act::Emit])
    .acts(6, &[Act::Forget])
    .acts(8, &[Act::Emit]);
  plan.stall_timeout = Duration::from_secs(STALL);

  let mut acts: Vec<(Moment, Timed)> = (1..=LAST_TICK)
    .map(|tick| (at(tick), Timed::Drain))
    .collect();
  acts.extend([
    (at(1), Timed::Send(Priority::Batch, 1)),
    (at(1), Timed::Send(Priority::Interactive, 3)),
    (at(2), Timed::Send(Priority::Batch, 2)),
    (at(2), Timed::Reserve(Priority::Batch, 4)),
    (at(3), Timed::Send(Priority::Batch, 5)),
    (at(3), Timed::DropHeld(4)),
    (at(4), Timed::Send(Priority::Batch, 6)),
    (at(5), Timed::GiveUp(3, Some(1))),
    (at(5), Timed::Send(Priority::Batch, 7)),
    (at(6), Timed::ReleaseScope(1)),
    (at(7), Timed::Send(Priority::Batch, 8)),
    (at(8), Timed::EndInput),
  ]);
  acts.sort_by_key(|&(moment, _)| moment);
  let script = Script {
    acts,
    steps: 25_000,
    freeze: None,
  };
  (plan, script)
}

#[test]
fn keyed_same_seed_gives_the_same_run() {
  let seeds: &[u64] = if cfg!(miri) {
    &[7]
  } else {
    &[7, 1_234_567, u64::MAX]
  };
  for &seed in seeds {
    let label = format!("Movable seed {seed}");
    let (p1, s1) = keyed_reference(MemberKind::Thread);
    let (p2, s2) = keyed_reference(MemberKind::Thread);
    let first = Sim::<KeyedField<Movable>>::run_keyed(p1, s1, seed, &label);
    let second = Sim::<KeyedField<Movable>>::run_keyed(p2, s2, seed, &label);
    assert_eq!(first.events(), second.events(), "{label}");
    assert_eq!(first.below().sent(), second.below().sent(), "{label}");
    for id in [1, 2, 3, 5, 6, 7, 8] {
      assert_eq!(first.outcome(id), second.outcome(id), "{label} item {id}");
    }

    let label = format!("Pinned seed {seed}");
    let (p1, s1) = keyed_reference(MemberKind::Thread);
    let (p2, s2) = keyed_reference(MemberKind::Thread);
    let first = Sim::<KeyedField<Pinned>>::run_keyed(p1, s1, seed, &label);
    let second = Sim::<KeyedField<Pinned>>::run_keyed(p2, s2, seed, &label);
    assert_eq!(first.events(), second.events(), "{label}");
    assert_eq!(first.below().sent(), second.below().sent(), "{label}");
  }
}

fn keyed_freeze_sweep<M: Mobility<Trace>>(kind: MemberKind, tag: &str) {
  let (plan, _) = keyed_reference(kind);
  let mut unfrozen = Sim::<KeyedField<M>>::keyed(plan);
  unfrozen.trace_places();
  unfrozen.launch();
  let mut ended = false;
  for tick in 1..=LAST_TICK {
    unfrozen.advance(Duration::from_secs(tick));
    unfrozen.below().drain(1);
    match tick {
      1 => {
        unfrozen.send(Priority::Batch, 1);
        unfrozen.send(Priority::Interactive, 3);
      }
      2 => {
        unfrozen.send(Priority::Batch, 2);
        let _ = unfrozen.reserve(Priority::Batch, 4);
      }
      3 => {
        unfrozen.send(Priority::Batch, 5);
        if unfrozen.field.held_permits.contains_key(&4) {
          unfrozen.drop_reserve(4);
        }
      }
      4 => {
        unfrozen.send(Priority::Batch, 6);
      }
      5 => {
        let _ = unfrozen.give_up(3, Some(1));
        unfrozen.send(Priority::Batch, 7);
      }
      6 => {
        let _ = unfrozen.release_scopes(|&s| s == 1);
      }
      7 => {
        unfrozen.send(Priority::Batch, 8);
      }
      8 if !ended => {
        unfrozen.end_input();
        ended = true;
      }
      _ => {}
    }
    unfrozen.settle();
    if unfrozen.is_done() {
      break;
    }
  }
  unfrozen.finished();

  let members = if cfg!(miri) { 1 } else { 3 };
  for index in (0..members).map(MemberIndex::new) {
    let counts = landings(unfrozen.places(index));
    let counts = if cfg!(miri) {
      counts.get(counts.len() / 2).copied().into_iter().collect()
    } else {
      counts
    };
    for count in counts {
      let (plan, mut script) = keyed_reference(kind);
      // Remove the fixed EndInput so `run_keyed` ends input via `end_by_freeze`.
      script
        .acts
        .retain(|(_, act)| !matches!(act, Timed::EndInput));
      script.freeze = Some((index, count));
      let label = format!("{tag} {kind:?} freeze ({index}, {count})");
      let _ = Sim::<KeyedField<M>>::run_keyed(plan, script, 7, &label);
    }
  }
}

#[test]
fn keyed_one_member_frozen_at_each_instant_of_a_run() {
  keyed_freeze_sweep::<Movable>(MemberKind::Thread, "Movable");
  keyed_freeze_sweep::<Pinned>(MemberKind::Thread, "Pinned");
}

fn keyed_properties() -> ProptestConfig {
  if cfg!(miri) {
    ProptestConfig {
      cases: 2,
      rng_seed: RngSeed::Fixed(0x5EED),
      failure_persistence: None,
      ..ProptestConfig::default()
    }
  } else {
    ProptestConfig::with_cases(64)
  }
}

proptest! {
  #![proptest_config(keyed_properties())]

  #[test]
  fn keyed_every_schedule_ends_on_its_oracles(drawn in drawn_keyed(true, true)) {
    let _ = run_drawn_keyed(&drawn, MemberKind::Thread, None);
  }

  #[test]
  fn keyed_a_graceful_stop_ends_whatever_is_held((drawn, stop) in drawn_keyed_stop()) {
    run_drawn_keyed_stop(&drawn, &stop, MemberKind::Thread);
  }

  #[test]
  fn task_keyed_every_schedule_ends_on_its_oracles(drawn in drawn_keyed(true, true)) {
    let _ = run_drawn_keyed(&drawn, MemberKind::Task, None);
  }

  #[test]
  fn task_keyed_a_graceful_stop_ends_whatever_is_held((drawn, stop) in drawn_keyed_stop()) {
    run_drawn_keyed_stop(&drawn, &stop, MemberKind::Task);
  }
}

#[test]
fn keyed_freeze_holds_over_random_schedules() {
  check_keyed_random_freezes(MemberKind::Thread);
}

#[test]
fn task_keyed_freeze_holds_over_random_schedules() {
  check_keyed_random_freezes(MemberKind::Task);
}

#[test]
fn a_cancelled_task_leaves_its_other_streams_to_others() {
  let g0 = Gate(10);
  let g1 = Gate(1);
  let mut plan = Plan::standing(MemberKind::Task, 2)
    .address(99, 30, None, true)
    .address(1, 10, None, false)
    .address(2, 20, None, false)
    .address(3, 10, None, true)
    .address(4, 20, None, false)
    .address(5, 20, None, true)
    .address(6, 40, None, true)
    .acts(99, &[Act::Stall(g0)])
    .acts(3, &[Act::Stall(g1)]);
  plan.stall_timeout = Duration::from_secs(3);
  plan.backoff = Duration::ZERO;
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Occupy one member on g0 so `owner` takes both key 10 and key 20.
  sim.send(Priority::Batch, 99);
  sim.settle();
  sim.send(Priority::Batch, 1);
  sim.send(Priority::Batch, 2);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  assert_eq!(sim.outcome(2), Some(Ok(2)));
  let owner = sim.worker(1).expect("owner");
  assert_eq!(sim.worker(2), Some(owner));
  let owner_g = sim.current(owner.index());
  let s2 = sim.stream_of(2).expect("stream 2");

  // Stall `owner` mid-poll on key 10 item 3, then release the other member from g0.
  sim.send(Priority::Batch, 3);
  sim.settle();
  assert!(!sim.gens[owner_g].is_parked());
  sim.open(g0);
  sim.settle();
  let other = sim.worker(99).expect("other");
  assert_ne!(other.index(), owner.index());

  // Queue items 4 and 5 on key 20 (owned by `owner`), which wait while `owner` stands.
  sim.send(Priority::Batch, 4);
  sim.send(Priority::Batch, 5);
  sim.settle();
  assert_eq!(sim.outcome(4), None);
  assert_eq!(sim.outcome(5), None);

  // Fence, reclaim, and cancel `owner`: its second stream (key 20) is handed off and worked by
  // `other` from where item 2 left off, while `owner` is still stalled inside its poll.
  sim.advance(Duration::from_secs(6));
  assert!(matches!(sim.outcome(3), Some(Err(Unanswered::Blamed(_)))));
  assert!(sim.gens[owner_g].cancelled);
  assert!(!sim.gens[owner_g].ended);
  assert_eq!(sim.outcome(4), Some(Ok(4)));
  assert_eq!(sim.outcome(5), Some(Ok(5)));
  assert_eq!(sim.worker(4).map(|m| m.index()), Some(other.index()));
  assert_eq!(sim.worker(5).map(|m| m.index()), Some(other.index()));

  let seen = sim.seen_by_stream(s2);
  let ids: Vec<u64> = seen.iter().map(|&(id, ..)| id).collect();
  assert_eq!(ids, [2, 4, 5]);
  assert_eq!(seen[0].2, seen[1].2);
  assert_eq!(seen[1].2, seen[2].2);
  assert_eq!(sim.ended_fate(s2).map(|(f, _)| f), Some(Fate::Whole));

  // Queue item 6 on key 40 while `other` is held, then let `owner`'s cancelled poll finish: it
  // must take nothing after the fence and drop to its end.
  sim.hold(other.index());
  let turns_before = sim.gens[owner_g].turns();
  sim.send(Priority::Batch, 6);
  sim.open(g1);
  while sim.can_move(owner_g) {
    sim.member_step(owner_g);
    sim.audit("a member");
  }
  assert!(sim.gens[owner_g].ended);
  assert_eq!(
    sim.gens[owner_g].turns(),
    turns_before,
    "cancelled task must take nothing after its fence"
  );
  assert_eq!(sim.outcome(6), None);

  sim.release(other.index());
  sim.advance(Duration::from_secs(7));
  assert_eq!(sim.outcome(6), Some(Ok(6)));
  end(&mut sim);
}

#[test]
fn task_road_k_ended_stream_lent_to_hung_member_promotes_at_fence() {
  run_road_k_ended_stream_lent_to_hung_member_promotes_at_fence(MemberKind::Task);
}

#[test]
fn task_road_k_prime_pinned_stream_of_lost_member_promotes_at_fence() {
  run_road_k_prime_pinned_stream_of_lost_member_promotes_at_fence(MemberKind::Task);
}

#[test]
fn task_road_k_double_prime_movable_released_stream_dropped_by_free_member() {
  run_road_k_double_prime_movable_released_stream_dropped_by_free_member(MemberKind::Task);
}

#[test]
fn task_a_stream_given_up_is_told_once_after_its_last_output() {
  run_a_stream_given_up_is_told_once_after_its_last_output(MemberKind::Task);
}

#[test]
fn task_a_hole_in_a_stream_ends_it_given_up() {
  run_a_hole_in_a_stream_ends_it_given_up(MemberKind::Task);
}

#[test]
fn task_the_last_item_given_up_ends_its_stream_given_up() {
  run_the_last_item_given_up_ends_its_stream_given_up(MemberKind::Task);
}

#[test]
fn task_a_stream_answered_to_its_end_is_whole() {
  run_a_stream_answered_to_its_end_is_whole(MemberKind::Task);
}

#[test]
fn task_a_body_gives_up_its_stream_and_keeps_its_state() {
  run_a_body_gives_up_its_stream_and_keeps_its_state(MemberKind::Task);
}

#[test]
fn task_a_body_that_gives_up_on_the_last_item_ends_no_stream_whole() {
  run_a_body_that_gives_up_on_the_last_item_ends_no_stream_whole(MemberKind::Task);
}

#[test]
fn task_a_loss_mid_stream_then_a_later_scope_starts_fresh() {
  run_a_loss_mid_stream_then_a_later_scope_starts_fresh(MemberKind::Task);
}

#[test]
fn task_a_later_scope_interrupts_the_earlier_stream() {
  run_a_later_scope_interrupts_the_earlier_stream(MemberKind::Task);
}

#[test]
fn task_a_later_scope_waits_for_a_stream_that_is_ending() {
  run_a_later_scope_waits_for_a_stream_that_is_ending(MemberKind::Task);
}

#[test]
fn task_a_keyed_members_work_ends_with_its_teams() {
  run_a_keyed_members_work_ends_with_its_teams(MemberKind::Task);
}

#[test]
fn task_a_member_lost_in_a_graceful_stop_leaves_its_streams_to_others() {
  run_a_member_lost_in_a_graceful_stop_leaves_its_streams_to_others(MemberKind::Task);
}

#[test]
fn task_a_late_check_in_after_a_sweep() {
  run_a_late_check_in_after_a_sweep(MemberKind::Task);
}

#[test]
fn task_a_pinned_streams_end_waits_for_its_members_turn() {
  run_a_pinned_streams_end_waits_for_its_members_turn(MemberKind::Task);
}

#[test]
fn task_a_streams_state_that_hangs_in_its_drop_is_fenced() {
  run_a_streams_state_that_hangs_in_its_drop_is_fenced(MemberKind::Task);
}

#[test]
fn task_keyed_same_seed_gives_the_same_run() {
  let seeds: &[u64] = if cfg!(miri) {
    &[7]
  } else {
    &[7, 1_234_567, u64::MAX]
  };
  for &seed in seeds {
    let label = format!("Task Movable seed {seed}");
    let (p1, s1) = keyed_reference(MemberKind::Task);
    let (p2, s2) = keyed_reference(MemberKind::Task);
    let first = Sim::<KeyedField<Movable>>::run_keyed(p1, s1, seed, &label);
    let second = Sim::<KeyedField<Movable>>::run_keyed(p2, s2, seed, &label);
    assert_eq!(first.events(), second.events(), "{label}");
    assert_eq!(first.below().sent(), second.below().sent(), "{label}");
    for id in [1, 2, 3, 5, 6, 7, 8] {
      assert_eq!(first.outcome(id), second.outcome(id), "{label} item {id}");
    }

    let label = format!("Task Pinned seed {seed}");
    let (p1, s1) = keyed_reference(MemberKind::Task);
    let (p2, s2) = keyed_reference(MemberKind::Task);
    let first = Sim::<KeyedField<Pinned>>::run_keyed(p1, s1, seed, &label);
    let second = Sim::<KeyedField<Pinned>>::run_keyed(p2, s2, seed, &label);
    assert_eq!(first.events(), second.events(), "{label}");
    assert_eq!(first.below().sent(), second.below().sent(), "{label}");
  }
}

#[test]
fn task_keyed_one_member_frozen_at_each_instant_of_a_run() {
  keyed_freeze_sweep::<Movable>(MemberKind::Task, "Movable");
  keyed_freeze_sweep::<Pinned>(MemberKind::Task, "Pinned");
}

#[test]
fn graceful_shutdown_serves_successor_behind_unsent_ending_permit() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, Some(1), true)
    .address(2, 10, Some(2), true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Hold an unsent ending permit under scope 1, then send an item under scope 2.
  sim
    .reserve(Priority::Batch, 1)
    .expect("reserve ending permit on scope 1");
  sim.send(Priority::Batch, 2);
  sim.settle();

  // Graceful shutdown with unlimited deadline must serve queued scope 2 and reach Stopped.
  sim.stop(Stopping::Graceful, None);
  sim.advance(Duration::from_secs(5));
  assert_eq!(
    sim.outcome(2),
    Some(Ok(2)),
    "queued successor stream must be served during graceful shutdown"
  );
  sim.finished();
}

#[test]
fn graceful_shutdown_serves_successor_behind_worked_predecessor_with_unsent_ending_permit() {
  let plan = Plan::standing(MemberKind::Thread, 2)
    .address(1, 10, Some(1), false)
    .address(2, 10, Some(1), true)
    .address(3, 10, Some(2), true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Work item 1 on scope 1 so its stream holds a resting state, then hold an unsent ending permit.
  sim.send(Priority::Batch, 1);
  sim.settle();
  assert_eq!(sim.outcome(1), Some(Ok(1)));
  sim
    .reserve(Priority::Batch, 2)
    .expect("reserve ending permit on worked scope 1");
  sim.send(Priority::Batch, 3);
  sim.settle();

  // Graceful shutdown with unlimited deadline must finish scope 1's state, promote scope 2, and stop.
  sim.stop(Stopping::Graceful, None);
  sim.advance(Duration::from_secs(5));
  assert_eq!(
    sim.outcome(3),
    Some(Ok(3)),
    "queued successor stream must be served after worked predecessor's final state hand-out"
  );
  sim.finished();
}

#[test]
fn a_graceful_stop_waits_for_no_permit_of_a_stream_in_front() {
  // The first stream's ending reserve is let go behind a second stream, and a permit of its own is
  // held on: nothing ends it, and nothing comes to it once the team refuses.
  for kind in [MemberKind::Thread, MemberKind::Task] {
    let plan = Plan::standing(kind, 2)
      .address(1, 10, Some(1), false)
      .address(2, 10, Some(1), true)
      .address(3, 10, Some(2), true);
    let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
    sim.launch();
    sim.reserve(Priority::Batch, 1).expect("a permit under 1");
    sim.reserve(Priority::Batch, 2).expect("the last under 1");
    sim.send(Priority::Batch, 3);
    sim.drop_reserve(2);
    sim.settle();
    assert_eq!(sim.outcome(3), None, "it waits behind the first stream");

    sim.stop(Stopping::Graceful, None);
    sim.advance(Duration::from_secs(5));
    assert_eq!(sim.outcome(3), Some(Ok(3)), "{kind:?}");
    sim.finished();
  }
}

#[test]
fn release_ends_stream_opened_under_implicit_latest_scope() {
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 1)
    .address(99, 99, None, true)
    .acts(99, &[Act::Stall(g1)])
    .address(1, 10, Some(1), false)
    .address(2, 10, None, false)
    .address(3, 10, Some(1), true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // Keep the lone member busy so key 10's items remain queued.
  sim.send(Priority::Batch, 99);
  sim.settle();

  // Teach key 10's line scope 1, then open a stream without specifying a scope, then send an
  // explicitly scoped item under scope 1 into that same stream.
  sim.reserve(Priority::Batch, 1).expect("reserve k/1");
  sim.drop_reserve(1);
  sim.send(Priority::Batch, 2);
  sim.send(Priority::Batch, 3);
  assert_eq!(
    sim.stream_of(2),
    sim.stream_of(3),
    "explicit k/1 item joined the stream opened under implicit latest scope 1"
  );

  let ended = sim.release_scopes(|&scope| scope == 1);
  sim.open(g1);
  sim.settle();
  assert_eq!(
    ended, 1,
    "releasing scope 1 must end the stream opened under implicit latest scope 1"
  );
  assert_eq!(
    sim.outcome(3),
    Some(Err(Unanswered::Displaced(Displacement::Released))),
    "explicitly scoped item queued under released scope 1 must read Released"
  );
  end(&mut sim);
}

#[test]
fn give_up_finds_stream_opened_under_implicit_latest_scope() {
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 1)
    .address(99, 99, None, true)
    .acts(99, &[Act::Stall(g1)])
    .address(1, 10, Some(1), false)
    .address(2, 10, None, false)
    .address(3, 10, Some(1), true);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  sim.send(Priority::Batch, 99);
  sim.settle();

  sim.reserve(Priority::Batch, 1).expect("reserve k/1");
  sim.drop_reserve(1);
  sim.send(Priority::Batch, 2);
  sim.send(Priority::Batch, 3);
  assert_eq!(sim.stream_of(2), sim.stream_of(3));

  let found = sim.give_up(10, Some(1));
  sim.open(g1);
  sim.settle();
  assert!(
    found,
    "scoped give_up(10, Some(1)) must find the stream opened under implicit latest scope 1"
  );
  assert_eq!(
    sim.outcome(3),
    Some(Err(Unanswered::Displaced(Displacement::GivenUp)))
  );
  end(&mut sim);
}

#[test]
fn released_scope_stays_refused_after_empty_line_is_reclaimed() {
  let plan = Plan::standing(MemberKind::Thread, 1)
    .address(1, 10, Some(1), false)
    .address(2, 10, Some(1), false);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  sim.reserve(Priority::Batch, 1).expect("reserve k/1");
  assert_eq!(sim.release_scopes(|&scope| scope == 1), 1);
  sim.drop_reserve(1);

  let refused = sim
    .reserve(Priority::Batch, 2)
    .expect_err("a later reserve under a released scope must be refused as Released");
  assert!(
    matches!(
      refused,
      crate::TryRefused::Refused(Refused::Displaced(Displacement::Released))
    ),
    "expected Released refusal, got {refused:?}"
  );
  end(&mut sim);
}

#[test]
fn a_later_item_is_filed_under_the_lane_its_stream_was_opened_in() {
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 1)
    .address(1, 10, None, false)
    .address(2, 10, None, true)
    .acts(1, &[Act::Stall(g1)]);
  let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
  sim.launch();

  // The stream is opened in Batch, and item 2 joins it by a reserve that names Interactive.
  sim.send(Priority::Batch, 1);
  sim.settle();
  sim.send(Priority::Interactive, 2);
  sim.open(g1);
  sim.settle();
  assert_eq!(sim.outcome(2), Some(Ok(2)));

  let item2_lane = sim.log_entries().into_iter().find_map(|entry| match entry {
    Logged::Mark(Mark::Begun, filing) if filing.origin == 2 => Some(filing.lane),
    _ => None,
  });
  assert_eq!(item2_lane, Some(fairlane::Lane::index(Priority::Batch)));
  end(&mut sim);
}

#[test]
fn reassigned_event_reports_handed_off_and_displaced_streams() {
  for kind in [MemberKind::Thread, MemberKind::Task] {
    let m0 = MemberIndex::new(0);
    let m1 = MemberIndex::new(1);
    let gen0 = Member::new(m0, Generation::new(0));

    // Movable reclaim hands off the surviving stream resting on the lost member.
    {
      let plan = Plan::standing(kind, 2)
        .address(1, 10, None, false)
        .address(2, 20, None, false)
        .address(3, 10, None, true)
        .address(4, 20, None, true)
        .acts(3, &[Act::Lose]);
      let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
      sim.launch();
      sim.hold(m1);
      sim.send(Priority::Batch, 1);
      sim.send(Priority::Batch, 2);
      sim.settle();
      sim.release(m1);
      sim.send(Priority::Batch, 3);
      sim.settle();

      assert!(
        sim.events().iter().any(|(_, e)| {
          matches!(
            e,
            Event::Reassigned(r)
              if r.member() == gen0 && r.handed_off() == 1 && r.displaced() == 0
          )
        }),
        "{kind:?} movable reclaim must report Event::Reassigned(handed_off=1): {:?}",
        sim.events()
      );
      sim.send(Priority::Batch, 4);
      sim.settle();
      assert_eq!(sim.outcome(4), Some(Ok(4)));
      end(&mut sim);
    }

    // Pinned reclaim displaces the other open stream resting on the lost member.
    {
      let plan = Plan::standing(kind, 2)
        .address(1, 10, None, false)
        .address(2, 20, None, false)
        .address(3, 10, None, true)
        .acts(3, &[Act::Lose]);
      let mut sim = Sim::<KeyedField<Pinned>>::keyed(plan);
      sim.launch();
      sim.hold(m1);
      sim.send(Priority::Batch, 1);
      sim.send(Priority::Batch, 2);
      sim.settle();
      sim.release(m1);
      sim.send(Priority::Batch, 3);
      sim.settle();

      assert!(
        sim.events().iter().any(|(_, e)| {
          matches!(
            e,
            Event::Reassigned(r)
              if r.member() == gen0 && r.handed_off() == 0 && r.displaced() == 1
          )
        }),
        "{kind:?} pinned reclaim must report Event::Reassigned(displaced=1): {:?}",
        sim.events()
      );
      end(&mut sim);
    }

    // Pass-over hands off a starved member's movable stream and reports Event::Reassigned.
    {
      let plan = Plan::standing(kind, 2)
        .address(1, 10, None, false)
        .address(2, 10, None, true);
      let mut sim = Sim::<KeyedField<Movable>>::keyed(plan);
      sim.launch();
      sim.hold(m1);
      sim.send(Priority::Batch, 1);
      sim.settle();
      sim.release(m1);
      sim.settle();

      sim.hold(m0);
      sim.send(Priority::Batch, 2);
      sim.advance(Duration::from_secs(2));
      assert!(
        sim.events().iter().any(|(_, e)| {
          matches!(
            e,
            Event::Reassigned(r)
              if r.member() == gen0 && r.handed_off() == 1 && r.displaced() == 0
          )
        }),
        "{kind:?} pass-over must report Event::Reassigned(handed_off=1): {:?}",
        sim.events()
      );
      assert_eq!(sim.outcome(2), Some(Ok(2)));
      sim.release(m0);
      end(&mut sim);
    }
  }
}
