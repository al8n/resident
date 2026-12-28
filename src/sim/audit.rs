//! What the `Sim` reads of its team: after every step, and at the end of a run.

use core::fmt;
use std::collections::{BTreeMap, HashSet};

use fairlane::Moment;

use super::{
  Sim,
  field::{Field, stream_items_map},
  plan::Act,
};
use crate::{
  Displacement, Event, Fate, Fingerprint, Member, MemberState, OutcomeKind, RetirementCause,
  Unanswered,
  cell::Taken,
  fixtures::{Entry, Filing, KINDS, Log},
  member::Mark,
  streams::StreamId,
};

/// Where a reading was made: after which step, of whom, at which moment, and in which run.
pub(super) struct Here<'a> {
  pub(super) step: u64,
  pub(super) actor: &'a str,
  pub(super) now: Moment,
  pub(super) label: &'a str,
}

impl fmt::Display for Here<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "after step {} of {}, at {:?}",
      self.step, self.actor, self.now
    )?;
    if self.label.is_empty() {
      Ok(())
    } else {
      write!(f, ", in {}", self.label)
    }
  }
}

/// What the log entries read so far say of one item.
#[derive(Debug, Clone, Default)]
pub(super) struct Marked {
  /// Told `begun`, and since then neither `requeued` nor `settled`.
  pub(super) begun: bool,
  /// Told `settled`.
  pub(super) settled: bool,
  /// Outcome kind recorded when the ticket's claim was settled.
  ticket_outcome: Option<OutcomeKind>,
  /// Marks recorded for this item in order.
  pub(super) history: Vec<Mark>,
}

/// What an order tells below of an item one of whose outputs it lost.
const LOST: Fate = Fate::GivenUp(OutcomeKind::Displaced);

/// The calls of a downstream that `log` holds: its outputs, and its marks.
fn calls_of(log: &Log) -> Vec<Entry> {
  let mut entries = log.entries();
  entries.retain(|entry| matches!(entry, Entry::Sent(_) | Entry::Mark(..) | Entry::Ended(..)));
  entries
}

impl<F: Field> Sim<F> {
  /// The readings after every step. `actor` names who made it.
  pub(super) fn audit(&mut self, actor: &str) {
    self.after_step();
    let here = Here {
      step: self.steps,
      actor,
      now: self.now,
      label: &self.label,
    };
    self.field.audit(&here);
    self.field.audit_with_sim(
      &self.gens,
      self.supervisor.as_ref(),
      self.answer.is_empty(),
      &self.plan,
      &here,
    );
    self.cells_follow_the_state(&here);
    self.every_item_is_in_one_place(&here);
    self.every_clone_is_counted(&here);
    self.no_gauge_passes_its_bound(&here);
    Self::the_marks_agree(
      &self.log,
      &self.field,
      &mut self.marked,
      &mut self.ended_streams,
      &mut self.log_read,
      &here,
    );
    if self.ordered.is_some() && !F::STREAMS {
      Self::an_ordered_lane_is_in_order(
        &self.below_log,
        &mut self.below_next,
        &mut self.below_read,
        &here,
      );
    }
    if let Some(told) = self.told_at_finish {
      assert_eq!(
        self.events.len(),
        told,
        "nothing follows the finish, {here}: {:?}",
        &self.events[told..]
      );
    }
  }

  /// Every generation that the supervisor reads in another generation, or in a state that is not
  /// `Building`, `Serving` or `Leaving`, has its cells closed; and a downstream cell is full only
  /// for a generation that was enlisted. Read once the driver has no action left.
  fn cells_follow_the_state(&self, here: &Here<'_>) {
    let Some(supervisor) = self.supervisor.as_ref() else {
      return;
    };
    if !self.answer.is_empty() {
      return;
    }
    for generation in &self.gens {
      let index = generation.member.index();
      let live = supervisor.generation(index) == generation.member.generation()
        && matches!(
          supervisor.state(index),
          MemberState::Building | MemberState::Serving | MemberState::Leaving
        );
      let full = match generation.downstream().take(None) {
        Taken::Held((clone, parked)) => {
          let _ = generation
            .downstream()
            .put(clone, parked, &crate::cell::LateMarks::new());
          true
        }
        Taken::Nothing | Taken::Closed => false,
      };
      if !live {
        assert!(
          generation.closed && !full && generation.claims().in_hand() == 0,
          "the cells of {:?} follow its state, {here}",
          generation.member
        );
      }
      assert!(
        generation.enlisted || !full,
        "only an enlisted generation's cell is full: {:?}, {here}",
        generation.member
      );
    }
  }

  /// Every ticket that was committed and is not settled is in exactly one place: the channel, a
  /// member's hands between its take and its lend, a generation's claims, or the team's late lends.
  /// No ticket is settled twice.
  fn every_item_is_in_one_place(&self, here: &Here<'_>) {
    let mut unsettled = 0;
    for (id, stub) in &self.stubs {
      let outcomes = stub.outcomes();
      assert!(
        outcomes.len() <= 1,
        "ticket {id} is settled once, {here}: {outcomes:?}"
      );
      if outcomes.is_empty() && !self.unsent.contains(id) && !self.left_out.contains(id) {
        unsettled += 1;
      }
    }
    if self.done {
      return;
    }
    let queued = self.field.queued();
    let resting = self.field.resting();
    let taken: usize = self.gens.iter().map(super::Gen::taken).sum();
    let in_hand: usize = self
      .gens
      .iter()
      .map(|generation| generation.claims().in_hand())
      .sum();
    let lent = self.lends.claims_waiting();
    assert_eq!(
      unsettled,
      queued + resting + taken + in_hand + lent,
      "every ticket is in one place, {here}: {queued} queued, {resting} resting, {taken} taken, \
       {in_hand} in hand, {lent} lent late"
    );
  }

  /// `below.clones()` is the driver's, the flusher's, one for each downstream cell that reads
  /// full, and the clones that wait in the guard; less the driver's and the flusher's once the
  /// finish ran.
  fn every_clone_is_counted(&self, here: &Here<'_>) {
    let mut counted =
      usize::from(self.driver.is_some()) + usize::from(self.flusher.cell().has_clone());
    for generation in &self.gens {
      if let Taken::Held((clone, parked)) = generation.downstream().take(None) {
        let _ = generation
          .downstream()
          .put(clone, parked, &crate::cell::LateMarks::new());
        counted += 1;
      }
    }
    counted += self.letting.letting.clones.len();
    counted += self
      .guard
      .iter()
      .map(|batch| batch.letting.clones.len())
      .sum::<usize>();
    counted += self.clones_out;
    // Between two steps no lane's inner is out.
    counted += self
      .ordered
      .as_ref()
      .and_then(std::sync::Weak::upgrade)
      .map_or(0, |lanes| lanes.inners());
    assert_eq!(
      self.below.clones(),
      counted,
      "every clone is counted, {here}"
    );
  }

  /// Behind an order, the node below is told each lane's outputs and `settled` marks by their
  /// ordinals, and each item's outputs before its `settled`.
  fn an_ordered_lane_is_in_order(
    log: &Log,
    next: &mut BTreeMap<usize, u64>,
    read: &mut usize,
    here: &Here<'_>,
  ) {
    let entries = log.entries();
    for entry in &entries[*read..] {
      let (filing, ends) = match *entry {
        Entry::Sent(filing) => (filing, false),
        Entry::Mark(Mark::Settled(_), filing) => (filing, true),
        _ => continue,
      };
      let next = next.entry(filing.lane).or_default();
      assert!(
        filing.ordinal >= *next,
        "{filing:?} is told below in its turn, and not after {next}, {here}"
      );
      *next = filing.ordinal + u64::from(ends);
    }
    *read = entries.len();
  }

  /// Behind an order, at the end of a team that no abort ended: of each lane, every item before
  /// the first one that the team told no `settled` was passed on whole: its outputs, and its fate.
  /// Where one of its outputs is not below, its fate there says that it was given up. A stream has
  /// its order already: each call that a keyed team made is one that the node below was made.
  fn an_order_passed_everything_on(&self) {
    if self.ordered.is_none() {
      return;
    }
    if F::STREAMS {
      assert_eq!(
        self.calls_below(),
        calls_of(&self.log),
        "an order passes a stream's calls on, in {}",
        self.label
      );
      return;
    }
    if self.aborted {
      return;
    }
    let told = |log: &Log| {
      let mut items: BTreeMap<(usize, u64), (usize, Option<Fate>)> = BTreeMap::new();
      for entry in log.entries() {
        match entry {
          Entry::Sent(filing) => items.entry((filing.lane, filing.ordinal)).or_default().0 += 1,
          Entry::Mark(Mark::Settled(fate), filing) => {
            items.entry((filing.lane, filing.ordinal)).or_default().1 = Some(fate);
          }
          Entry::Mark(_, filing) => {
            items.entry((filing.lane, filing.ordinal)).or_default();
          }
          _ => {}
        }
      }
      items
    };
    let below = told(&self.below_log);
    let mut held = std::collections::BTreeSet::new();
    let mut next: BTreeMap<usize, u64> = BTreeMap::new();
    for ((lane, ordinal), (sent, fate)) in told(&self.log) {
      let expected = next.entry(lane).or_default();
      if fate.is_none() || ordinal != *expected {
        held.insert(lane);
      }
      *expected = ordinal + 1;
      if held.contains(&lane) {
        continue;
      }
      let (passed, read) = below.get(&(lane, ordinal)).copied().unwrap_or_default();
      assert!(
        (passed == sent && read == fate) || (passed <= sent && read == Some(LOST)),
        "lane {lane}, ordinal {ordinal}: the team sent {sent} outputs and told {fate:?}; the node \
         below has {passed}, and was told {read:?}, in {}",
        self.label
      );
    }
  }

  /// The calls that the node below was made, in their order.
  pub(super) fn calls_below(&self) -> Vec<Entry> {
    calls_of(&self.below_log)
  }

  /// Field-specific gauges and quarantine capacity stay within their bounds.
  fn no_gauge_passes_its_bound(&self, here: &Here<'_>) {
    self
      .field
      .audit_gauges(&self.plan, &self.resolved, &self.gens, here);
    assert!(
      self.quarantine.len() <= self.resolved.team().quarantine(),
      "the quarantine is within its capacity, {here}"
    );
  }

  /// No item is told `settled` twice; no output and no mark follows `settled`, but for a tail,
  /// which comes once its item's ticket is settled; an item is told
  /// `begun` only while no member has it begun and unsettled; `requeued`, only after its `begun`;
  /// every `settled` mark arrives only after its ticket is settled and carries the fate of that
  /// outcome; and in a keyed team no mark or output of a stream follows its one `ended`.
  fn the_marks_agree(
    log: &Log,
    field: &F,
    marked: &mut BTreeMap<u64, Marked>,
    ended_streams: &mut BTreeMap<StreamId, (Fate, Filing)>,
    read: &mut usize,
    here: &Here<'_>,
  ) {
    let entries = log.entries();
    for entry in &entries[*read..] {
      match *entry {
        Entry::Settled(id, kind) => {
          marked.entry(id).or_default().ticket_outcome = Some(kind);
        }
        Entry::Sent(filing) => {
          let item = marked.entry(filing.origin).or_default();
          assert!(
            !item.settled,
            "item {} has an output after its settled mark, {here}",
            filing.origin
          );
          if let Some(stream) = field.item_stream(filing.origin) {
            assert!(
              !ended_streams.contains_key(&stream),
              "stream {stream:?} has an output under item {} after its ended mark, {here}",
              filing.origin
            );
          }
        }
        Entry::Tail(filing) => {
          let item = marked.entry(filing.origin).or_default();
          assert!(
            item.ticket_outcome.is_some(),
            "a tail of item {} comes behind its outcome, {here}",
            filing.origin
          );
        }
        Entry::Mark(mark, filing) => {
          if let Some(stream) = field.item_stream(filing.origin) {
            assert!(
              !ended_streams.contains_key(&stream),
              "stream {stream:?} has mark {mark:?} under item {} after its ended mark, {here}",
              filing.origin
            );
          }
          let item = marked.entry(filing.origin).or_default();
          match mark {
            Mark::Begun => {
              assert!(
                !item.begun && !item.settled,
                "item {} is told begun once at a time, {here}",
                filing.origin
              );
              item.begun = true;
            }
            Mark::Requeued => {
              assert!(
                item.begun && !item.settled,
                "item {} is told requeued after its begun and before settled, {here}",
                filing.origin
              );
              item.begun = false;
            }
            Mark::Settled(fate) => {
              assert!(
                !item.settled,
                "item {} is told settled once, {here}",
                filing.origin
              );
              let outcome = item.ticket_outcome.unwrap_or_else(|| {
                panic!(
                  "item {} is told settled before its ticket is settled, {here}",
                  filing.origin
                )
              });
              assert_eq!(
                fate,
                Fate::of(outcome),
                "item {}'s settled mark carries the fate of its outcome ({outcome:?}), {here}",
                filing.origin
              );
              item.settled = true;
              item.begun = false;
            }
          }
          item.history.push(mark);
        }
        Entry::Ended(fate, filing) => {
          assert!(
            F::STREAMS,
            "a pooled team told the end of a stream, under item {}, {here}",
            filing.origin
          );
          let stream = field.item_stream(filing.origin).unwrap_or_else(|| {
            panic!(
              "ended told under item {} with no recorded stream, {here}",
              filing.origin
            )
          });
          assert!(
            marked.get(&filing.origin).is_some_and(|m| m.settled),
            "stream {stream:?} told ended under item {} before its settled mark, {here}",
            filing.origin
          );
          let earlier = ended_streams.insert(stream, (fate, filing));
          assert!(
            earlier.is_none(),
            "stream {stream:?} told ended more than once (under item {}), {here}",
            filing.origin
          );
        }
        Entry::Flush | Entry::Envelope => {}
      }
    }
    *read = entries.len();
  }

  /// The run's last readings, once the team has finished and the guard has run.
  ///
  /// # Panics
  ///
  /// Where the team has not finished, or a reading fails.
  pub(super) fn finished(&mut self) {
    self.settle();
    assert!(self.done, "the team has finished");
    let mut detached_prepared = std::collections::BTreeSet::new();
    for generation in &self.gens {
      let ids = generation.held_prepared_ids();
      if generation.ended {
        assert!(
          ids.is_empty(),
          "ended generation {:?} still holds prepared values {ids:?}",
          generation.member
        );
      } else {
        detached_prepared.extend(ids);
      }
    }
    self.field.audit_finished(&detached_prepared);
    self.every_claim_is_settled_once();
    self.every_settled_item_has_its_mark();
    self.every_advanced_item_has_its_stage_marks();
    self.every_marked_stream_heard_ended();
    self.isolation();
    self.every_answered_output_was_sent();
    self.an_order_passed_everything_on();
    self.nothing_is_left();
    self.the_counts_hold();
  }

  /// Every item that reached `advance` in a pipelined run had marks reading `(begun, requeued)+,
  /// begun` before any `settled`.
  fn every_advanced_item_has_its_stage_marks(&self) {
    for &id in self.advance_made.keys() {
      let history = self
        .marked
        .get(&id)
        .map(|m| m.history.as_slice())
        .unwrap_or_default();
      assert!(
        history.len() >= 3
          && history[0] == Mark::Begun
          && history[1] == Mark::Requeued
          && history[2] == Mark::Begun,
        "advanced item {id} must see begun, requeued, begun before settled: {history:?}"
      );
    }
  }

  /// In a keyed run, every stream that had any item told `settled` heard one `ended` after its
  /// last mark, unless an item of it is in `untold_marks` or `left_out`, or its `Ended` was left
  /// in `untold_fates` under `aborted || flusher_last_clone_panicked`.
  fn every_marked_stream_heard_ended(&self) {
    if !F::STREAMS {
      return;
    }
    let Some(trace_log) = self.field.trace_log() else {
      return;
    };
    let by_stream = {
      let log = trace_log
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
      stream_items_map(&log)
    };
    for (stream, items) in by_stream {
      let any_marked = items
        .iter()
        .any(|id| self.marked.get(id).is_some_and(|item| item.settled));
      if !any_marked {
        assert!(
          !self.ended_streams.contains_key(&stream),
          "stream {stream:?} heard `ended` without any `settled` mark"
        );
        continue;
      }
      let excused = items.iter().any(|id| {
        self.untold_marks.contains(id)
          || self.left_out.contains(id)
          || self.untold_fates.contains(id)
      });
      if !excused {
        assert!(
          self.ended_streams.contains_key(&stream),
          "stream {stream:?} (items {items:?}) had a `settled` mark and never heard `ended` \
           (aborted={}, last_clone_panicked={})",
          self.aborted,
          self.flusher_last_clone_panicked
        );
      }
    }
  }

  /// Every claim is settled exactly once, or was handed back to its producer unsent, or is one
  /// that the law names as left out, which nobody settled. None reads `Dropped`.
  fn every_claim_is_settled_once(&self) {
    for (id, stub) in &self.stubs {
      let outcomes = stub.outcomes();
      if self.unsent.contains(id) || self.left_out.contains(id) {
        assert!(
          outcomes.is_empty(),
          "ticket {id} is settled by nobody: {outcomes:?}"
        );
        continue;
      }
      assert_eq!(
        outcomes.len(),
        1,
        "ticket {id} is settled exactly once: {outcomes:?}"
      );
      assert!(
        !matches!(outcomes[0], Err(Unanswered::Dropped)),
        "ticket {id} does not read `Dropped`"
      );
    }
  }

  /// Every settled ticket was told `settled` once, except those left untold on one of the four
  /// named untold roads: an aborting stop's finish closing the flusher cell, a mark withheld for an
  /// act still in flight, a member returning after the team's last flush, or a downstream whose
  /// clone panicked at the team's last flush.
  fn every_settled_item_has_its_mark(&self) {
    for id in self.stubs.keys() {
      if self.unsent.contains(id) || self.left_out.contains(id) {
        continue;
      }
      let told = self.marked.get(id).is_some_and(|item| item.settled);
      if !told {
        assert!(
          self.untold_marks.contains(id),
          "settled ticket {id} was never told `settled` on any allowed untold road (aborted={}, \
           last_clone_panicked={})",
          self.aborted,
          self.flusher_last_clone_panicked
        );
      }
    }
  }

  /// An item reads `Blamed` only where its own script panics or stalls; `Quarantined` only where
  /// an item of its fingerprint read `Blamed`. The quarantine holds each fingerprint that an item
  /// was blamed under, and no other. In a run with no fence, no death of the team, and no
  /// stop before its last item was settled, every item whose caller did not let go, and whose
  /// script is empty or `Emit` alone, reads `Answered`, or `Quarantined`; or `Faulted`, where an
  /// item of its turn returned `Recoverable`; or `Displaced(Undelivered)`, where it emits into a
  /// lane the node below closed.
  fn isolation(&self) {
    let outcome = |id: u64| self.stubs[&id].outcome();
    let blamed: Vec<u64> = self
      .stubs
      .keys()
      .copied()
      .filter(|&id| matches!(outcome(id), Some(Err(Unanswered::Blamed(_)))))
      .collect();
    let mut losses: Vec<Member> = Vec::new();
    for &id in &blamed {
      if let Some(Err(Unanswered::Blamed(lost))) = outcome(id) {
        assert!(
          !losses.contains(&lost.member()),
          "one loss blames item {id} beside another: {lost:?}"
        );
        losses.push(lost.member());
      }
    }
    let contents: HashSet<Fingerprint> = blamed
      .iter()
      .filter_map(|&id| self.plan.fingerprint_of(id))
      .collect();
    for content in &contents {
      assert!(
        self.quarantine.blamed(content).is_some(),
        "an item was blamed, and its content is not quarantined: {content:?}"
      );
    }
    assert_eq!(
      self.quarantine.len(),
      contents.len(),
      "a content is quarantined that no item was blamed under"
    );
    let frozen: Vec<Member> = self
      .gens
      .iter()
      .filter(|generation| generation.frozen)
      .map(|generation| generation.member)
      .collect();
    for &id in &blamed {
      // An item that rested in a frozen member's claims may read `Blamed` by that member's loss.
      if let Some(Err(Unanswered::Blamed(lost))) = outcome(id)
        && frozen.contains(&lost.member())
      {
        continue;
      }
      let is_culprit = |acts: &[Act]| {
        acts.iter().any(|act| {
          matches!(
            act,
            Act::Panic | Act::Stall(_) | Act::Await(_) | Act::SpinRequestUndeclared
          )
        })
      };
      let culprit = is_culprit(self.plan.acts_of(id))
        || is_culprit(self.plan.prepare_acts_of(id, false))
        || is_culprit(self.plan.prepare_acts_of(id, true));
      assert!(
        culprit,
        "item {id} reads `Blamed`, and its script neither panics nor stalls"
      );
    }
    for &id in self.stubs.keys() {
      if matches!(outcome(id), Some(Err(Unanswered::Quarantined(_)))) {
        let fingerprint = self.plan.fingerprint_of(id);
        assert!(
          fingerprint.is_some()
            && blamed
              .iter()
              .any(|&other| self.plan.fingerprint_of(other) == fingerprint),
          "item {id} reads `Quarantined`, and no item of its fingerprint was blamed"
        );
      }
    }
    let died = self
      .events
      .iter()
      .any(|(_, event)| matches!(event, Event::Died(_)));
    let stopped_early = self.stop_at.is_some_and(|stop| stop < self.last_settled_at);
    let downstream_panicked = self.events.iter().any(|(_, event)| {
      matches!(
        event,
        Event::CallbackPanicked(panic)
          if matches!(
            panic.call(),
            crate::CallbackKind::PollReady
              | crate::CallbackKind::Send
              | crate::CallbackKind::Clone
          ) || (self.plan.ordered.is_some() && panic.call() == crate::CallbackKind::PollFlush)
      )
    });
    if F::STREAMS
      || self.fenced
      || self.reclaimed_by_hook
      || died
      || stopped_early
      || !frozen.is_empty()
      || downstream_panicked
      || self.below.is_closed()
    {
      return;
    }
    for &id in self.stubs.keys() {
      if self.withdrawn.contains(&id) || self.unsent.contains(&id) || self.left_out.contains(&id) {
        continue;
      }
      let plain = matches!(self.plan.acts_of(id), [] | [Act::Emit]);
      if !plain {
        continue;
      }
      let reads = outcome(id);
      let fine = match &reads {
        Some(Ok(_) | Err(Unanswered::Quarantined(_))) => true,
        Some(Err(Unanswered::Faulted(_))) => self.faulted.contains(&id),
        Some(Err(Unanswered::Displaced(Displacement::Undelivered))) => {
          self.plan.acts_of(id).contains(&Act::Emit)
            && self
              .lanes
              .get(&id)
              .is_some_and(|&lane| self.below.is_lane_closed(lane))
        }
        _ => false,
      };
      assert!(fine, "item {id} reads `Answered`: {reads:?}");
    }
  }

  /// Every item that reads `Answered`, and whose script holds `Emit`, has its output in the node
  /// below's record, unless an aborting stop came.
  fn every_answered_output_was_sent(&self) {
    if self.aborted {
      return;
    }
    let sent = self.below.sent();
    // An order says so below where it lost an output of an item's.
    let lost = |id: u64| {
      self.plan.ordered.is_some()
        && self
          .below
          .marks()
          .iter()
          .any(|&(mark, filing)| filing.origin == id && mark == Mark::Settled(LOST))
    };
    for (&id, stub) in &self.stubs {
      let emits = self.plan.acts_of(id).contains(&Act::Emit);
      if emits && matches!(stub.outcome(), Some(Ok(_))) {
        assert!(
          sent.iter().any(|&(_, (item, _))| item == id) || lost(id),
          "item {id}'s output reached the node below"
        );
      }
    }
  }

  /// No clone is left, but those the law names as left out, and the node below saw its producer
  /// end where none is; every cell of every generation is closed; no timer is armed.
  fn nothing_is_left(&self) {
    assert_eq!(
      self.below.clones(),
      self.clones_out,
      "no clone is left but the law's own"
    );
    assert_eq!(
      self.below.ended(),
      self.clones_out == 0,
      "the node below saw its producer end, where no clone is out"
    );
    for generation in &self.gens {
      assert!(
        generation.closed,
        "the cells of {:?} are closed",
        generation.member
      );
    }
    if let Some(service) = self.service.as_ref() {
      assert_eq!(
        service.producers(),
        0,
        "every declared service sees its end of input once the team has finished"
      );
    }
    assert!(self.armed.is_empty(), "no timer is armed: {:?}", self.armed);
  }

  /// No member retired before its consecutive losses reached the restart limit, as each loss's
  /// report read them; the team died once at most; and the stop's report reads the hooks that
  /// returned, the threads told `Detached`, and, of each outcome, the tickets that had read it as
  /// the report was made.
  fn the_counts_hold(&self) {
    let limit = self.plan.restart_limit;
    for (at, (_, event)) in self.events.iter().enumerate() {
      let Event::Retired(retirement) = event else {
        continue;
      };
      if !matches!(retirement.cause(), RetirementCause::RestartLimit) {
        continue;
      }
      let index = retirement.member().index();
      let count = self.events[..at]
        .iter()
        .rev()
        .find_map(|(_, event)| match event {
          Event::Lost(report) if report.loss().member().index() == index => {
            Some(report.consecutive_losses())
          }
          _ => None,
        });
      assert!(
        count.is_some_and(|count| count >= limit),
        "member {index} retired at its restart limit"
      );
    }
    let deaths = self
      .events
      .iter()
      .filter(|(_, event)| matches!(event, Event::Died(_)))
      .count();
    assert!(deaths <= 1, "the team died once at most");
    let detached = self
      .events
      .iter()
      .filter(|(_, event)| matches!(event, Event::Detached(_)))
      .count();
    let stopped = self.events.iter().find_map(|(_, event)| match event {
      Event::Stopped(report) => Some(report),
      _ => None,
    });
    let report = stopped.expect("the finish told `Stopped`");
    assert_eq!(
      report.finished(),
      self.hooks_at_finish,
      "the stop's report counts the hooks that returned"
    );
    assert_eq!(
      report.detached(),
      detached,
      "the stop's report counts the threads told `Detached`"
    );
    for kind in KINDS {
      // A claim that is dropped with what held it reads `Dropped`, and nobody counts it.
      if kind != OutcomeKind::Dropped {
        assert_eq!(
          report.count(kind),
          self.read_at_finish[kind.index()],
          "the stop's report counts each ticket that read {kind:?}"
        );
      }
    }
  }

  /// How many tickets have read each outcome so far, each at its kind's index.
  pub(super) fn outcomes_so_far(&self) -> [usize; OutcomeKind::COUNT] {
    let mut read = [0; OutcomeKind::COUNT];
    for outcome in self.stubs.values().flat_map(|stub| stub.outcomes()) {
      let kind = match outcome {
        Ok(_) => OutcomeKind::Answered,
        Err(why) => why.kind(),
      };
      read[kind.index()] += 1;
    }
    read
  }
}
