#![allow(dead_code, reason = "driven from part 1e")]
//! A team's supervisor: the pure machine that is told what happened to the team's members, and
//! answers what its driver does.

use core::time::Duration;

use crate::{Generation, ledger::Stage};

/// A member's losses in a row: one count for each stage, one for the losses in no stage, the
/// generation each stage's count is from, and a loss forgiven before its own fact came.
#[derive(Debug, Clone)]
pub(crate) struct ConsecutiveLosses {
  /// The losses counted on each stage since it last returned `Ok`, at the stage's slot.
  stages: [u32; 3],
  /// The losses counted in no stage since any stage last returned `Ok`.
  outside: u32,
  /// The generation each stage's count is from: the one whose `Ok` last cleared it.
  since: [Generation; 3],
  /// The generation whose loss is forgiven: a suspect explained it before its own fact came.
  forgiven: Option<Generation>,
}

impl ConsecutiveLosses {
  /// No loss yet.
  pub(crate) const fn new() -> Self {
    Self {
      stages: [0; 3],
      outside: 0,
      since: [Generation::new(0); 3],
      forgiven: None,
    }
  }

  /// Rule r2: one more loss, on `stage`; `None`, in no stage.
  pub(crate) fn add(&mut self, stage: Option<Stage>) {
    match stage {
      Some(stage) => {
        let count = &mut self.stages[stage.slot()];
        *count = count.saturating_add(1);
      }
      None => self.outside = self.outside.saturating_add(1),
    }
  }

  /// Rule r1: `stage` returned `Ok` in `generation`. That stage's count is 0, and is from that
  /// generation; the count of the losses in no stage is 0 too.
  pub(crate) fn clear(&mut self, stage: Stage, generation: Generation) {
    self.stages[stage.slot()] = 0;
    self.since[stage.slot()] = generation;
    self.outside = 0;
  }

  /// The member's consecutive losses: its largest stage count, plus its losses in no stage.
  pub(crate) fn total(&self) -> u32 {
    let largest = self.stages.into_iter().max().unwrap_or(0);
    largest.saturating_add(self.outside)
  }

  /// Rule r4: the loss of the generation `lost` was explained. It leaves the count for `work`,
  /// where it is still in it: where that count is above zero, and is from `lost` or an earlier
  /// generation. A fresh `Ok` of a later generation has taken it out already.
  pub(crate) fn explain(&mut self, lost: Generation) {
    let work = Stage::Work.slot();
    if lost >= self.since[work] && self.stages[work] > 0 {
      self.stages[work] -= 1;
    }
  }

  /// Row S5a's second line: the loss of `generation` is forgiven, before its own fact came.
  pub(crate) fn forgive(&mut self, generation: Generation) {
    self.forgiven = Some(generation);
  }

  /// Whether the loss of `generation` is forgiven. It spends the mark, where the mark names that
  /// generation.
  pub(crate) fn is_forgiven(&mut self, generation: Generation) -> bool {
    if self.forgiven == Some(generation) {
      self.forgiven = None;
      true
    } else {
      false
    }
  }
}

/// The wait before a rebuild: nothing for a count of 0 or 1; from 2 on, `backoff × 2^(count − 2)`,
/// and never more than `max_backoff`. It saturates.
pub(crate) fn delay(consecutive_losses: u32, backoff: Duration, max_backoff: Duration) -> Duration {
  let Some(doublings) = consecutive_losses.checked_sub(2) else {
    return Duration::ZERO;
  };
  backoff
    .saturating_mul(1_u32 << doublings.min(31))
    .min(max_backoff)
}

#[cfg(test)]
mod tests;
