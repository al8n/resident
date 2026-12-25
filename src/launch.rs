//! Shared team launch: starts the supervisor task, waits for every member's first build to stand
//! or for launch refusal, and hands back the [`Team`] and its producer handle.

use core::{marker::PhantomData, mem, num::NonZeroUsize, panic::AssertUnwindSafe};
use std::panic::catch_unwind;

use agnostic_lite::{JoinHandle as _, RuntimeLite};
use futures_channel::{mpsc, oneshot};

use crate::{
  BuildFailure, Claim, Downstream, LaunchFailure, MemberFailure, Observer, Parts, Staffed,
  Stopping, Team, TeamOptions, Unstaffed,
  cell::LateMarks,
  claim::{LateLends, dispose},
  driver::{
    Counted, Driver, DriverConfig, DriverMode, FrameGuard, FramedDriver, Published, Raised, Record,
  },
  flusher::Flusher,
  held::Held,
  member::LaunchSlot,
  policy::TeamClock,
  quarantine::Quarantine,
  requests::ServiceCell,
  supervisor::Supervisor,
  sync::Arc,
  team::{ChannelSnapshot, Finished},
  ways::Ways,
};

/// What a launch finds of a part that it took before: none, since it takes each once.
pub(crate) const PART_TAKEN: &str = "a launch takes each of its parts once";

/// Shared team parts handed to a team kind's channel builder before the supervisor spawns.
pub(crate) struct LaunchParts<G: Claim> {
  pub(crate) clock: TeamClock,
  pub(crate) record: Arc<Record>,
  pub(crate) token: Counted,
  pub(crate) quarantine: Arc<Quarantine>,
  pub(crate) late: Arc<LateMarks<G::Origin>>,
  pub(crate) lends: Arc<LateLends<G>>,
  pub(crate) flusher: core::task::Waker,
}

/// The channel-specific pieces returned by a team kind's builder for [`launch`].
pub(crate) struct BuiltChannel<W, P> {
  pub(crate) way: W,
  pub(crate) producer: P,
  pub(crate) snapshot: std::sync::Arc<dyn ChannelSnapshot>,
  pub(crate) observer: std::sync::Arc<dyn Observer>,
}

/// Raises an aborting stop with no grace if a launch future is dropped while still pending.
struct LaunchGuard {
  record: Arc<Record>,
  armed: bool,
}

impl Drop for LaunchGuard {
  fn drop(&mut self) {
    if self.armed {
      self.record.stop.raise(Raised {
        stopping: Stopping::Aborting,
        limit: None,
        grace: None,
      });
    }
  }
}

/// Closes the team's service cell if a launch is cancelled or fails before staffing.
struct LaunchServicesGuard {
  services: Arc<ServiceCell>,
  armed: bool,
}

impl Drop for LaunchServicesGuard {
  fn drop(&mut self) {
    if self.armed {
      // Handles on other teams' inputs: their tokens are owed now, and not at the next sample.
      self.services.close();
    }
  }
}

/// Launches a team of any [`Ways`] and [`DriverMode`], calling `build_channel` to make its ways,
/// producer handle, and snapshot view out of the shared launch parts.
pub(crate) async fn launch<R, M, W, D, Obs, P>(
  runtime: R,
  team_options: &TeamOptions,
  width: NonZeroUsize,
  mut parts: Parts<M::Build, D, Obs>,
  build_channel: impl FnOnce(
    LaunchParts<W::Claim>,
    &mut Held<Obs>,
  ) -> Result<BuiltChannel<W, P>, LaunchFailure<M::Error>>,
) -> Result<Staffed<P>, Unstaffed<M::Error>>
where
  R: RuntimeLite,
  W: Ways,
  M: DriverMode<W> + 'static,
  D: Downstream<<W::Claim as Claim>::Origin, M::Output>,
  Obs: Observer,
{
  let _ = runtime;
  #[cfg(feature = "test-util")]
  let clock = parts
    .clock
    .take()
    .map_or_else(TeamClock::monotonic, TeamClock::manual);
  #[cfg(not(feature = "test-util"))]
  let clock = TeamClock::monotonic();

  let (record, first_token) = Record::new();
  let quarantine = Arc::new(Quarantine::new(team_options.quarantine()));
  let late = Arc::new(LateMarks::new());
  let lends = Arc::new(LateLends::new());
  let flusher = Arc::new(Flusher::new());

  let BuiltChannel {
    way,
    producer,
    snapshot: channel_view,
    observer,
  } = match build_channel(
    LaunchParts {
      clock,
      record: Arc::clone(&record),
      token: first_token,
      quarantine: Arc::clone(&quarantine),
      late: Arc::clone(&late),
      lends: Arc::clone(&lends),
      flusher: flusher.waker().clone(),
    },
    &mut parts.observer,
  ) {
    Ok(built) => built,
    Err(cause) => return Err(Unstaffed::new(cause)),
  };

  let services = Arc::new(mem::take(&mut parts.services).build());
  let finished = Arc::new(Finished::new());
  let (facts_tx, facts_rx) = mpsc::unbounded();
  let (launch_tx, launch_rx) = oneshot::channel();
  // Held: dropped while the launch is pending, it lets this caller's waker go under a catch.
  let mut launch_rx = Held::new(launch_rx);
  let (shutdown_tx, shutdown_rx) = oneshot::channel();

  let launch_slots: Vec<Arc<LaunchSlot<M::Error>>> =
    (0..width.get()).map(|_| LaunchSlot::new()).collect();
  let launch_instant = <R::Instant as agnostic_lite::time::Instant>::now();
  let (supervisor, initial_actions) = Supervisor::launch(
    team_options,
    width,
    M::kind(),
    fairlane::Moment::from_nanos(0),
  );
  record.publish(|published| {
    *published = Published::initial(
      width.get(),
      supervisor.stall_timeout(),
      supervisor.build_timeout(),
    );
  });

  let frame = FrameGuard {
    active: true,
    services: Arc::clone(&services),
    record: Arc::clone(&record),
    finished,
    stops: (0..width.get()).map(|_| None).collect(),
    member_handles: (0..width.get()).map(|_| None).collect(),
    flusher_handle: None,
    shutdown_tx: Some(shutdown_tx),
    launch_tx: Some(launch_tx),
    launch_slots,
  };
  let driver = Driver::<R, M, W, D>::new(DriverConfig {
    launch: launch_instant,
    team_options: team_options.clone(),
    supervisor,
    initial_actions,
    facts_tx,
    facts_rx,
    way,
    quarantine: Arc::clone(&quarantine),
    record: Arc::clone(&record),
    late,
    lends,
    flusher,
    services: Arc::clone(&services),
    driver_clone: parts.downstream.take().expect(PART_TAKEN),
    build: std::sync::Arc::new(parts.build.take().expect(PART_TAKEN)),
    observer,
    #[cfg(all(feature = "test-util", not(loom)))]
    stepper: parts.stepper.take(),
    #[cfg(feature = "replay")]
    tape: parts.tape.take(),
    mode: PhantomData,
  });

  let mut services_guard = LaunchServicesGuard {
    services,
    armed: true,
  };
  let mut launch_guard = LaunchGuard {
    record: Arc::clone(&record),
    armed: true,
  };

  let supervisor_future = Driver::run_framed(FramedDriver { frame, driver });
  // The closure submits the supervisor task alone; if it panics, `FramedDriver` drops and cancels
  // `launch_tx`. If `detach()` panics after submission, `launch_guard` stays armed and raises an
  // aborting stop so the running supervisor shuts down cleanly.
  match catch_unwind(AssertUnwindSafe(move || R::spawn(supervisor_future))) {
    Ok(handle) => {
      if let Err(payload) = catch_unwind(AssertUnwindSafe(move || handle.detach())) {
        dispose(payload);
        return Err(supervisor_dropped_error(&record));
      }
    }
    Err(payload) => {
      dispose(payload);
      launch_guard.armed = false;
      return Err(supervisor_dropped_error(&record));
    }
  }

  let result = match launch_rx.get_mut() {
    Some(launch_rx) => launch_rx.await,
    None => Err(oneshot::Canceled),
  };
  launch_guard.armed = false;

  match result {
    Ok(Ok(())) => {
      services_guard.armed = false;
      let team = Team::new(record, quarantine, shutdown_rx, channel_view);
      Ok(Staffed { team, producer })
    }
    Ok(Err(unstaffed)) => Err(
      unstaffed
        .into_inner()
        .unwrap_or_else(|| supervisor_dropped_error(&record)),
    ),
    Err(_) => Err(supervisor_dropped_error(&record)),
  }
}

/// Builds the typed launch failure reported when the supervisor task cannot be started or is
/// dropped by its runtime before answering the launch.
fn supervisor_dropped_error<E>(record: &Record) -> Unstaffed<E> {
  let index = record.first_unbuilt_member();
  let error = std::io::Error::other("the runtime dropped the team's supervisor");
  Unstaffed::new(LaunchFailure::Member(MemberFailure::new(
    index,
    BuildFailure::Thread(error),
  )))
}
