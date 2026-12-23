//! The freeze law's readings: what a team with a frozen member still does, read at every rest,
//! and once its stop has finished.

use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};

use fairlane::Moment;

use super::Sim;
use crate::{Generation, Priority, pooled::Band};

/// The bands that carry tickets, in the order the readings keep their commits.
const BANDS: [Band<Priority>; 3] = [
  Band::Suspect,
  Band::Work(Priority::Interactive),
  Band::Work(Priority::Batch),
];

/// One step of a member's place, as a run made it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Note {
  /// The generation that made it.
  pub(super) generation: Generation,
  /// Whether the step ended its generation.
  pub(super) ends: bool,
  /// Whether, once it was made, the member stood where it can be frozen.
  pub(super) stop_after: bool,
}

/// The counts of the steps after which a freeze lands at a place of its own: the first count of
/// each place, in order. A freeze asked for after a step falls at the member's next place to stop
/// on, in the same generation; a generation that ends first freezes nothing.
pub(super) fn landings(notes: &[Note]) -> Vec<u64> {
  let mut seen = BTreeSet::new();
  let mut counts = Vec::new();
  for (at, note) in notes.iter().enumerate() {
    let landing = notes[at..]
      .iter()
      .enumerate()
      .take_while(|(_, later)| later.generation == note.generation)
      .find(|(_, later)| later.ends || later.stop_after)
      .filter(|(_, later)| !later.ends)
      .map(|(after, _)| at + after);
    if let Some(landing) = landing
      && seen.insert(landing)
    {
      counts.push(u64::try_from(at + 1).expect("a count of steps fits in 64 bits"));
    }
  }
  counts
}

/// What the readings keep of a run.
#[derive(Debug, Default)]
pub(super) struct Clauses {
  /// The moment each item of each ticket band was committed at, by its ordinal there.
  commits: [Vec<Moment>; 3],
  /// The moment each grant of the node below was first seen at.
  grants: BTreeMap<u64, Moment>,
}

impl Sim {
  /// The freeze law's clauses are read in this run, at every rest; `label` names the run in what
  /// a failing reading says.
  pub(super) fn watch_clauses(&mut self, label: String) {
    self.clauses = Some(Clauses::default());
    self.label = label;
  }

  /// Notes the moment of each commit since the last look: the moment `now`.
  pub(super) fn note_commits(&mut self) {
    let (Some(clauses), Some(rx)) = (self.clauses.as_mut(), self.rx.as_ref()) else {
      return;
    };
    let snapshot = rx.snapshot();
    for (commits, band) in clauses.commits.iter_mut().zip(BANDS) {
      let committed =
        usize::try_from(snapshot.committed(band)).expect("a count of commits fits in memory");
      commits.resize(committed.max(commits.len()), self.now);
    }
  }

  /// After every step: a wake that reached a frozen member begins its silence, and each commit
  /// is noted with its moment.
  pub(super) fn after_step(&mut self) {
    let now = self.now;
    for generation in &mut self.gens {
      generation.note_wake(now);
    }
    self.note_commits();
  }

  /// The readings at a rest, where the clauses are read: no item waits more than two sample
  /// periods for each frozen member beside a free member that waits for work; no unit granted
  /// below stands idle longer; and once a frozen member's silence has lasted the stall timeout
  /// and two sample periods, every claim it held is settled.
  pub(super) fn read_clauses(&mut self) {
    let Some(mut clauses) = self.clauses.take() else {
      return;
    };
    let frozen = self
      .gens
      .iter()
      .filter(|generation| generation.frozen)
      .count();
    let bound = self.plan.sample_period * 2 * u32::try_from(frozen).expect("a count of members");
    self.read_items(&clauses, bound);
    for grant in self.below.idle_grants() {
      let first = *clauses.grants.entry(grant).or_insert(self.now);
      assert!(
        self.now.saturating_since(first) <= bound,
        "the grant {grant} has stood idle since {first:?}, at {:?}, in {}",
        self.now,
        self.label
      );
    }
    let silence = self.plan.stall_timeout + self.plan.sample_period * 2;
    for generation in &mut self.gens {
      if let Some(from) = generation.silence_from
        && !generation.cleared
        && self.now.saturating_since(from) >= silence
      {
        assert_eq!(
          generation.claims().in_hand(),
          0,
          "what only the frozen {:?} may take is settled by {:?}, in {}",
          generation.member,
          self.now,
          self.label
        );
        generation.cleared = true;
      }
    }
    self.clauses = Some(clauses);
  }

  /// Where a free member waits for work, no item has been queued longer than `bound`.
  fn read_items(&self, clauses: &Clauses, bound: Duration) {
    let free = self.gens.iter().any(|generation| {
      generation.enlisted
        && !generation.closed
        && !generation.ended
        && !generation.frozen
        && !generation.held
        && generation.waits_for_work()
    });
    let Some(rx) = self.rx.as_ref().filter(|_| free) else {
      return;
    };
    let snapshot = rx.snapshot();
    for (commits, band) in clauses.commits.iter().zip(BANDS) {
      if snapshot.queued(band) == 0 {
        continue;
      }
      let oldest =
        usize::try_from(snapshot.received(band)).expect("a count of receives fits in memory");
      if let Some(&at) = commits.get(oldest) {
        assert!(
          self.now.saturating_since(at) <= bound,
          "an item queued at {at:?} still waits beside a free member at {:?}, in {}",
          self.now,
          self.label
        );
      }
    }
  }

  /// The stop that read the input's end finished by the stall timeout and two sample periods for
  /// each frozen member after that reading.
  pub(super) fn finish_clause(&self) {
    let frozen = self
      .gens
      .iter()
      .filter(|generation| generation.frozen)
      .count();
    let (Some(end), Some(finished)) = (self.stop_read_at, self.finished_at) else {
      panic!("the team stops and finishes, in {}", self.label);
    };
    let bound = self.plan.stall_timeout
      + self.plan.sample_period * 2 * u32::try_from(frozen).expect("a count of members");
    assert!(
      finished.saturating_since(end) <= bound,
      "a stop read at {end:?} finished at {finished:?}, in {}",
      self.label
    );
  }
}
