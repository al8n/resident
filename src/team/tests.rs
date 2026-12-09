use super::*;

#[test]
fn finished_counts_each_hook_once() {
  let finished = Finished::new();
  assert_eq!(finished.read(), 0);
  for _ in 0..3 {
    finished.add();
  }
  assert_eq!(finished.read(), 3);
}
