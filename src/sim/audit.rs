//! What the `Sim` reads of its team: after every step, and at the end of a run.

use core::fmt;
use std::collections::BTreeMap;

use fairlane::Moment;

use super::{Sim, plan::Act};
use crate::{
  Displacement, Event, Fate, Member, MemberState, OutcomeKind, Priority, RetirementCause,
  Unanswered,
  cell::Taken,
  fixtures::{Entry, Log},
  member::Mark,
  pooled::Band,
};

/// Where a reading was made: after which step, of whom, at which moment, and in which run.
struct Here<'a> {
  step: u64,
  actor: &'a str,
  now: Moment,
  label: &'a str,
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
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Marked {
  /// Told `begun`, and since then neither `requeued` nor `settled`.
  begun: bool,
  /// Told `settled`.
  settled: bool,
  /// Outcome kind recorded when the ticket's claim was settled.
  ticket_outcome: Option<OutcomeKind>,
}

/// The bands that carry tickets: the suspects', and each of the caller's lanes.
const TICKETS: [Band<Priority>; 3] = [
  Band::Suspect,
  Band::Work(Priority::Interactive),
  Band::Work(Priority::Batch),
];

impl Sim {
  /// The readings after every step. `actor` names who made it.
  pub(super) fn audit(&mut self, actor: &str) {
    self.after_step();
    let here = Here {
      step: self.steps,
      actor,
      now: self.now,
      label: &self.label,
    };
    self.cells_follow_the_state(&here);
    self.every_item_is_in_one_place(&here);
    self.every_clone_is_counted(&here);
    self.no_gauge_passes_its_bound(&here);
    Self::the_marks_agree(&self.log, &mut self.marked, &mut self.log_read, &here);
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
    let Some(rx) = self.rx.as_ref() else {
      return;
    };
    let snapshot = rx.snapshot();
    let queued: usize = TICKETS.iter().map(|&band| snapshot.queued(band)).sum();
    let taken: usize = self.gens.iter().map(super::Gen::taken).sum();
    let in_hand: usize = self
      .gens
      .iter()
      .map(|generation| generation.claims().in_hand())
      .sum();
    let lent = self.lends.claims_waiting();
    assert_eq!(
      unsettled,
      queued + taken + in_hand + lent,
      "every ticket is in one place, {here}: {queued} queued, {taken} taken, {in_hand} in hand, \
       {lent} lent late"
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
    assert_eq!(
      self.below.clones(),
      counted,
      "every clone is counted, {here}"
    );
  }

  /// Each lane's queue is within its capacity; the suspects', within the width times the largest
  /// batch ceiling; what a member holds, within the largest batch cap; the quarantine, within its
  /// capacity.
  fn no_gauge_passes_its_bound(&self, here: &Here<'_>) {
    let lanes = [Priority::Interactive, Priority::Batch];
    let cap = lanes
      .iter()
      .map(|&lane| self.resolved.batch(lane).get())
      .max()
      .unwrap_or(1);
    let ceiling = lanes
      .iter()
      .map(|&lane| self.resolved.batch_ceiling(lane).get())
      .max()
      .unwrap_or(1);
    if let Some(rx) = self.rx.as_ref() {
      let snapshot = rx.snapshot();
      for lane in lanes {
        assert!(
          snapshot.queued(Band::Work(lane)) <= self.plan.capacity,
          "the lane {lane:?} is within its capacity, {here}"
        );
      }
      assert!(
        snapshot.queued(Band::Suspect) <= self.plan.width * ceiling,
        "the suspects are within their bound, {here}"
      );
    }
    for generation in &self.gens {
      assert!(
        generation.claims().in_hand() + generation.taken() <= cap,
        "{:?} holds no more than a batch, {here}",
        generation.member
      );
    }
    assert!(
      self.quarantine.len() <= self.resolved.team().quarantine(),
      "the quarantine is within its capacity, {here}"
    );
  }

  /// No item is told `settled` twice; no output and no mark follows `settled`; an item is told
  /// `begun` only while no member has it begun and unsettled; `requeued`, only after its `begun`;
  /// and every `settled` mark arrives only after its ticket is settled and carries the fate of
  /// that outcome.
  fn the_marks_agree(
    log: &Log,
    marked: &mut BTreeMap<u64, Marked>,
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
        }
        Entry::Mark(mark, filing) => {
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
        }
        Entry::Ended(_, filing) => panic!(
          "a pooled team told the end of a stream, under item {}, {here}",
          filing.origin
        ),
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
    self.every_claim_is_settled_once();
    self.every_settled_item_has_its_mark();
    self.isolation();
    self.every_answered_output_was_sent();
    self.nothing_is_left();
    self.the_counts_hold();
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

  /// Every settled ticket was told `settled` once, except those left untold on one of the three
  /// named untold roads: an aborting stop's finish closing the flusher cell, a member returning
  /// after the team's last flush, or a downstream whose clone panicked at the team's last flush.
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
  /// an item of its fingerprint read `Blamed`. In a run with no fence, no death of the team, and no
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
      let culprit = self
        .plan
        .acts_of(id)
        .iter()
        .any(|act| matches!(act, Act::Panic | Act::Stall(_) | Act::SpinRequestUndeclared));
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
          )
      )
    });
    if self.fenced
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
    for (&id, stub) in &self.stubs {
      let emits = self.plan.acts_of(id).contains(&Act::Emit);
      if emits && matches!(stub.outcome(), Some(Ok(_))) {
        assert!(
          sent.iter().any(|&(_, (item, _))| item == id),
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
  /// returned, and the threads told `Detached`.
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
      self.hooks,
      "the stop's report counts the hooks that returned"
    );
    assert_eq!(
      report.detached(),
      detached,
      "the stop's report counts the threads told `Detached`"
    );
  }
}
