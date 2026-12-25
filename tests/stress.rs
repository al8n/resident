//! Real-thread stress scenarios over the public surface alone.

mod common;

use agnostic_lite::tokio::TokioRuntime;

/// Three threads; a producer's waker blocks on a gate inside one member's take while the other two
/// members serve every later item.
///
/// The channel-side chain defect for this scenario is covered by `fairlane`'s own
/// `a_granted_waker_that_blocks_holds_back_no_chain`.
#[test]
#[ignore = "the stress lane's"]
#[cfg_attr(miri, ignore)]
fn a_producers_waker_that_blocks_inside_a_take() {
  common::run_bounded("a_producers_waker_that_blocks_inside_a_take", || {
    common::producers_waker_that_blocks_inside_a_take(TokioRuntime)
  });
}

#[test]
#[ignore = "the stress lane's"]
#[cfg_attr(miri, ignore)]
fn a_member_frozen_in_a_door_leaves_no_clone() {
  common::run_bounded("a_member_frozen_in_a_door_leaves_no_clone", || {
    common::member_frozen_in_a_door_leaves_no_clone(TokioRuntime)
  });
}

#[test]
#[ignore = "the stress lane's"]
#[cfg_attr(miri, ignore)]
fn a_hung_threads_way_to_the_node_below() {
  common::run_bounded("a_hung_threads_way_to_the_node_below", || {
    common::hung_threads_way_to_the_node_below(TokioRuntime)
  });
}

#[test]
#[ignore = "the stress lane's"]
#[cfg_attr(miri, ignore)]
fn a_woken_task_that_is_not_run_is_passed_over() {
  common::run_bounded_workers("a_woken_task_that_is_not_run_is_passed_over", 2, || {
    common::woken_task_that_is_not_run_is_passed_over(TokioRuntime)
  });
}

#[test]
#[ignore = "the stress lane's"]
#[cfg_attr(miri, ignore)]
fn a_task_that_holds_the_supervisors_wake() {
  common::run_bounded_workers("a_task_that_holds_the_supervisors_wake", 2, || {
    common::task_that_holds_the_supervisors_wake(TokioRuntime)
  });
}

#[test]
#[ignore = "the stress lane's"]
#[cfg_attr(miri, ignore)]
fn a_stop_from_a_caller_that_then_hangs() {
  common::run_bounded_workers("a_stop_from_a_caller_that_then_hangs", 2, || {
    common::stop_from_a_caller_that_then_hangs(TokioRuntime)
  });
}

#[test]
#[ignore = "the stress lane's"]
#[cfg_attr(miri, ignore)]
fn a_services_end_of_input() {
  common::run_bounded("a_services_end_of_input", || {
    common::services_end_of_input(TokioRuntime)
  });
}

#[test]
#[ignore = "the stress lane's"]
#[cfg_attr(miri, ignore)]
fn keyed_four_threads_eight_producers_64_keys() {
  common::run_bounded("keyed_four_threads_eight_producers_64_keys", || {
    common::keyed_four_threads_eight_producers_64_keys(TokioRuntime)
  });
}
