//! R12: the suspects of one lost batch, each blamed alone.

use loom::{sync::Arc, thread};

use super::model;
use crate::{Generation, Member, MemberIndex, ledger::LostBatch};

#[test]
fn r12_one_suspect_explains_a_lost_batch() {
  model(|| {
    let batch = Arc::new(LostBatch::new(Member::new(
      MemberIndex::new(0),
      Generation::new(0),
    )));
    let suspects = [Arc::clone(&batch), batch].map(|batch| thread::spawn(move || batch.explain()));
    let explained: usize = suspects
      .into_iter()
      .map(|suspect| usize::from(suspect.join().unwrap()))
      .sum();
    assert_eq!(explained, 1);
  });
}
