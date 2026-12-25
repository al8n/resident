use core::time::Duration;

use super::super::{
  Sim,
  field::{KeyedField, Trace},
  plan::{Act, Gate, Plan},
  run::Draw,
};
use crate::{
  Displacement, Fate, MemberIndex, OutcomeKind, Priority, Refused, Unanswered,
  keyed::{Mobility, Movable, Pinned},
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
    assert!(matches!(err.refused, Refused::Quarantined(_)));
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

  // Once scope 1 is released too, the line leaves and scope 1 may open fresh.
  assert_eq!(sim.release_scopes(|&s| s == 1), 0);
  sim.send(Priority::Batch, 4);
  sim.settle();
  assert_eq!(sim.outcome(4), Some(Ok(4)));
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
    err.refused,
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

#[test]
fn road_k_ended_stream_lent_to_hung_member_promotes_at_fence() {
  let g1 = Gate(1);
  let mut plan = Plan::standing(MemberKind::Thread, 2)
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
fn road_k_prime_pinned_stream_of_lost_member_promotes_at_fence() {
  let g0 = Gate(10);
  let g1 = Gate(1);
  let mut plan = Plan::standing(MemberKind::Thread, 2)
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
fn road_k_double_prime_movable_released_stream_dropped_by_free_member() {
  let g0 = Gate(10);
  let g1 = Gate(1);
  let plan = Plan::standing(MemberKind::Thread, 2)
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

  // Hold m0, wake it with item 2, advance one sample period, then release m0 right beside the
  // second sample period's pass-over.
  sim.hold(m0);
  sim.send(Priority::Batch, 2);
  sim.advance(SECOND);
  sim.release(m0);
  sim.send(Priority::Batch, 3);
  sim.advance(Duration::from_secs(2));

  assert_eq!(sim.outcome(2), Some(Ok(2)));
  assert_eq!(sim.outcome(3), Some(Ok(3)));
  let s1 = sim.stream_of(1).expect("s1");
  let seen: Vec<u64> = sim
    .seen_by_stream(s1)
    .into_iter()
    .map(|(id, ..)| id)
    .collect();
  assert_eq!(seen, [1, 2, 3]);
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
