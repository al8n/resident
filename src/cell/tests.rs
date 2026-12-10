use core::{cell::Cell, panic::AssertUnwindSafe};
use std::panic::catch_unwind;

use super::*;

/// What a `take` found: the thing it holds, or the word for the state it met.
fn took<T>(taken: Taken<T>) -> Result<T, &'static str> {
  match taken {
    Taken::Held(thing) => Ok(thing),
    Taken::Nothing => Err("nothing"),
    Taken::Closed => Err("closed"),
  }
}

fn empty() -> Slot<u32> {
  Slot::new()
}

fn resting(thing: u32) -> Slot<u32> {
  let slot = Slot::new();
  assert_eq!(slot.fill(thing), Ok(()));
  slot
}

fn out(thing: u32) -> Slot<u32> {
  let slot = resting(thing);
  assert_eq!(took(slot.take()), Ok(thing));
  slot
}

fn closed() -> Slot<u32> {
  let slot = Slot::new();
  assert_eq!(slot.close(), None);
  slot
}

/// Puts `thing` into `slot` where its thing is not out, and answers what the defect read as: the
/// thing handed back, or, in a build with `debug_assert!`, the panic that refused it.
fn put_back_unasked(slot: &Slot<u32>, thing: u32) {
  match catch_unwind(AssertUnwindSafe(|| slot.put(thing))) {
    Ok(answer) => assert_eq!(answer, Err(thing)),
    Err(_) => assert!(cfg!(debug_assertions)),
  }
}

#[test]
fn r22_a_thing_brought_back_to_a_closed_cell_is_handed_back() {
  let slot = Slot::new();
  assert_eq!(slot.fill(7_u32), Ok(()));
  assert_eq!(took(slot.take()), Ok(7));
  assert_eq!(slot.close(), None);
  assert_eq!(slot.put(7), Err(7));
  assert_eq!(took(slot.take()), Err("closed"));
  assert_eq!(slot.fill(8), Err(8));
  assert_eq!(slot.close(), None);
}

#[test]
fn a_slot_moves_between_its_four_states() {
  // Empty.
  assert_eq!(took(empty().take()), Err("nothing"));
  let slot = empty();
  put_back_unasked(&slot, 1);
  assert_eq!(slot.fill(2), Ok(()));
  assert_eq!(slot.peek(|&thing| thing), Some(2));
  assert_eq!(empty().swap_where(3, |_| true), Err(3));
  assert_eq!(empty().peek(|&thing| thing), None);
  let slot = empty();
  assert_eq!(slot.close(), None);
  assert_eq!(took(slot.take()), Err("closed"));

  // Resting.
  assert_eq!(resting(1).fill(2), Err(2));
  let slot = resting(1);
  put_back_unasked(&slot, 2);
  assert_eq!(slot.peek(|&thing| thing), Some(1));
  assert_eq!(resting(1).close(), Some(1));
  let slot = resting(1);
  assert_eq!(took(slot.take()), Ok(1));
  assert_eq!(took(slot.take()), Err("nothing"));

  // Out.
  assert_eq!(out(1).fill(2), Err(2));
  assert_eq!(out(1).peek(|&thing| thing), None);
  assert_eq!(out(1).swap_where(2, |_| true), Err(2));
  assert_eq!(out(1).close(), None);
  let slot = out(1);
  assert_eq!(slot.put(1), Ok(()));
  assert_eq!(took(slot.take()), Ok(1));

  // Closed.
  assert_eq!(closed().fill(1), Err(1));
  assert_eq!(closed().put(1), Err(1));
  assert_eq!(closed().swap_where(1, |_| true), Err(1));
  assert_eq!(closed().peek(|&thing| thing), None);
  let slot = closed();
  assert_eq!(slot.close(), None);
  assert_eq!(took(slot.take()), Err("closed"));
}

#[test]
fn a_swap_changes_what_rests_only_where_its_test_holds() {
  let slot = resting(1);
  assert_eq!(slot.swap_where(2, |&thing| thing == 9), Err(2));
  assert_eq!(slot.peek(|&thing| thing), Some(1));
  assert_eq!(slot.swap_where(3, |&thing| thing == 1), Ok(1));
  assert_eq!(slot.peek(|&thing| thing), Some(3));
}

#[test]
fn a_downstream_cell_reads_the_word_of_the_clone_that_rests() {
  let cell = DownstreamCell::new();
  assert!(!cell.is_parked());
  assert_eq!(cell.fill(1_u32), Ok(()));
  assert!(!cell.is_parked());

  assert_eq!(took(cell.take()), Ok((1, false)));
  assert!(!cell.is_parked());
  assert_eq!(cell.put(1, true), Ok(()));
  assert!(cell.is_parked());

  // The word comes out with its clone, and goes back with it.
  assert_eq!(took(cell.take()), Ok((1, true)));
  assert!(!cell.is_parked());
  assert_eq!(cell.put(1, true), Ok(()));
  assert_eq!(cell.close(), Some(1));
  assert!(!cell.is_parked());
}

/// A downstream cell whose clone `1` rests with a wait parked in it.
fn parked() -> DownstreamCell<u32> {
  let cell = DownstreamCell::new();
  assert_eq!(cell.fill(1), Ok(()));
  assert_eq!(took(cell.take()), Ok((1, false)));
  assert_eq!(cell.put(1, true), Ok(()));
  cell
}

#[test]
fn pass_on_changes_a_parked_clone_and_no_other() {
  // Parked: the fresh clone rests in its place, with no wait, and the old one is answered.
  let cell = parked();
  assert_eq!(cell.pass_on(2), Ok(1));
  assert!(!cell.is_parked());
  assert_eq!(took(cell.take()), Ok((2, false)));

  // At rest, with no wait parked in it.
  let cell = DownstreamCell::new();
  assert_eq!(cell.fill(1), Ok(()));
  assert_eq!(cell.pass_on(2), Err(2));
  assert_eq!(took(cell.take()), Ok((1, false)));

  // Out.
  let cell = parked();
  assert_eq!(took(cell.take()), Ok((1, true)));
  assert_eq!(cell.pass_on(2), Err(2));
  assert_eq!(cell.put(1, true), Ok(()));
  assert!(cell.is_parked());

  // Closed.
  let cell = parked();
  assert_eq!(cell.close(), Some(1));
  assert_eq!(cell.pass_on(2), Err(2));
}

/// Compiles where `T` can be shared between threads.
fn shared<T: Send + Sync>() {}

#[test]
fn a_cell_is_shared_wherever_what_it_holds_is_sent() {
  // `Cell` is sent, and is never shared: a cell of one is shared all the same.
  shared::<Slot<Cell<u32>>>();
  shared::<DownstreamCell<Cell<u32>>>();
}
