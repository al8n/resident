//! Loom models for the request cell, the service cell, and passing on a starved request reserve.

use core::{
  future::Future,
  num::NonZeroUsize,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use fairlane::{DefaultPolicy, OwnedPermit, ReserveOwned, Single};
use loom::{
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread,
};

use super::{Bare, model};
use crate::{
  CallbackKind, Claim, Downstream, DownstreamClosed, Generation, Member, MemberIndex, Outcome,
  Parent, Priority, Refused, Service,
  catch::{Caught, discard, let_go},
  cell::Taken,
  claim::LateLends,
  driver::{Letting, OnDriver, Reach, TeamWords},
  heartbeat::Standing,
  park::{MemberWaker, park},
  record::{Counted, Record},
  requests::{
    ErasedReserve, GenRequestCell, ParkError, ParkedRequest, ReleaseReserve, RequestCell,
    ReserveImpl, ReservePoll, ServiceCellBuilder, ServiceHandle, ServiceRefusal, StartedReserve,
  },
};

/// A parked reserve paired with the service's input token and a drop counter, for checking that
/// the reserve is released once and its token drops once across a race with `close` / `pass_on`.
struct TrackedServiceReserve {
  reserve: Option<ReserveOwned<u8, Single, DefaultPolicy<Single>>>,
  token: Option<Counted>,
  released: Arc<AtomicUsize>,
}

impl ReleaseReserve for TrackedServiceReserve {
  fn release(mut self, caught: &mut Vec<Caught>) {
    if let Some(reserve) = self.reserve.take() {
      let_go(reserve, CallbackKind::Waker, caught);
    }
    if let Some(token) = self.token.take() {
      drop(token);
      self.released.fetch_add(1, Ordering::SeqCst);
    }
  }
}

impl Drop for TrackedServiceReserve {
  fn drop(&mut self) {
    if let Some(reserve) = self.reserve.take() {
      discard(reserve);
    }
    if let Some(token) = self.token.take() {
      drop(token);
      self.released.fetch_add(1, Ordering::SeqCst);
    }
  }
}

/// Exercises a door with its parked reserve out for one poll racing the driver's close (and
/// optionally a pass beforehand). The reserve is let go once, its grant passes on to the next
/// waiter, and the service's input count drops to zero once.
fn r27_run(with_pass: bool) {
  model(move || {
    let (tx, rx) = fairlane::bounded::<u8>(NonZeroUsize::MIN).unwrap();
    assert!(tx.try_send(Single, 0).is_ok());

    let (record, service_token) = Record::new();
    let released = Arc::new(AtomicUsize::new(0));
    let cell = Arc::new(RequestCell::<TrackedServiceReserve, ()>::new());

    // Member A parks its reserve first, and waiter B parks behind it; then one release grants A's
    // reserve.
    let mut a_res = tx.reserve_owned(Single);
    assert!(
      Pin::new(&mut a_res)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    let mut b_res = tx.reserve_owned(Single);
    assert!(
      Pin::new(&mut b_res)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    assert!(matches!(rx.try_recv(), Ok(Some(_))));

    assert!(
      cell
        .park(
          ParkedRequest::Reserve(TrackedServiceReserve {
            reserve: Some(a_res),
            token: Some(service_token),
            released: Arc::clone(&released),
          }),
          Waker::noop().clone(),
        )
        .is_ok()
    );

    let member = {
      let cell = Arc::clone(&cell);
      thread::spawn(move || {
        if let Taken::Held((ParkedRequest::Reserve(res), waker)) = cell.take() {
          // Bringing the reserve back to a cell closed meanwhile hands it back so the door lets
          // it go at once.
          if let Err(
            ParkError::Closed(ParkedRequest::Reserve(res), _)
            | ParkError::Occupied(ParkedRequest::Reserve(res), _),
          ) = cell.park(ParkedRequest::Reserve(res), waker)
          {
            res.release(&mut Vec::new());
          }
        }
      })
    };
    let driver = {
      let cell = Arc::clone(&cell);
      thread::spawn(move || {
        let mut caught = Vec::new();
        if with_pass {
          let _ = cell.pass_on(&mut caught);
        }
        let _ = cell.close(&mut caught);
      })
    };

    member.join().unwrap();
    driver.join().unwrap();

    // Assert while `cell` is still alive: nothing rests in the closed cell, the service's count
    // dropped to zero once, and the grant passed on to waiter B.
    assert_eq!(
      released.load(Ordering::SeqCst),
      1,
      "the reserve is let go once"
    );
    assert!(
      record.stop.take().is_some(),
      "the service's input count reached zero"
    );
    let granted_to_b = Pin::new(&mut b_res).poll(&mut Context::from_waker(Waker::noop()));
    assert!(
      matches!(granted_to_b, Poll::Ready(Ok(_))),
      "the grant passed on to the next waiter"
    );
    assert!(matches!(cell.take(), Taken::Closed));
    drop(granted_to_b);
    drop(b_res);
  });
}

#[test]
fn r27_a_requests_reserve_against_a_reclaim() {
  r27_run(false);
  r27_run(true);
}

#[derive(Clone, Copy)]
struct ModelSvc;

impl Service for ModelSvc {
  type Request = ();
  type Response = ();
  type Error = ();
  type Fault = ();
  type Lane = Priority;
}

/// Model reserve counting its own release.
struct ModelReserve {
  released: Arc<AtomicUsize>,
  active: bool,
}

impl ReleaseReserve for ModelReserve {
  fn release(mut self, _caught: &mut Vec<Caught>) {
    if self.active {
      self.active = false;
      self.released.fetch_add(1, Ordering::SeqCst);
    }
  }
}

impl Drop for ModelReserve {
  fn drop(&mut self) {
    if self.active {
      self.active = false;
      self.released.fetch_add(1, Ordering::SeqCst);
    }
  }
}

impl ReserveImpl<ModelSvc> for ModelReserve {
  fn poll_and_send(
    &mut self,
    _cx: &mut Context<'_>,
    _request: &mut Option<()>,
    _caught: &mut Vec<Caught>,
  ) -> ReservePoll<ModelSvc> {
    ReservePoll::Pending
  }
}

/// Model handle recording whether any reserve starts after `ServiceCell::close` returns.
struct ModelHandle {
  closed_returned: Arc<AtomicBool>,
  started: Arc<AtomicUsize>,
  started_after_close: Arc<AtomicBool>,
  released: Arc<AtomicUsize>,
  dropped: Arc<AtomicUsize>,
}

impl Drop for ModelHandle {
  fn drop(&mut self) {
    self.dropped.fetch_add(1, Ordering::SeqCst);
  }
}

impl ServiceHandle<ModelSvc> for ModelHandle {
  fn refusal(&self) -> Option<Refused> {
    None
  }

  fn start_reserve(&self, _lane: Priority) -> Result<StartedReserve<ModelSvc>, Box<Refused>> {
    if self.closed_returned.load(Ordering::SeqCst) {
      self.started_after_close.store(true, Ordering::SeqCst);
    }
    self.started.fetch_add(1, Ordering::SeqCst);
    Ok(StartedReserve::from_impl(ModelReserve {
      released: Arc::clone(&self.released),
      active: true,
    }))
  }
}

/// `Finish` closes the service cell while a late door tries to start a reserve. No reserve is
/// started after `ServiceCell::close` returns; any reserve started before the close meets its own
/// closed request cell and is let go at once.
#[test]
fn r28_the_service_cells_close_against_a_door() {
  model(|| {
    let closed_returned = Arc::new(AtomicBool::new(false));
    let started = Arc::new(AtomicUsize::new(0));
    let started_after_close = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));

    let mut builder = ServiceCellBuilder::new();
    builder.insert::<ModelSvc>(ModelHandle {
      closed_returned: Arc::clone(&closed_returned),
      started: Arc::clone(&started),
      started_after_close: Arc::clone(&started_after_close),
      released: Arc::clone(&released),
      dropped: Arc::clone(&dropped),
    });
    let services = Arc::new(builder.build());

    // By `Finish`, every generation's request cell has been closed by reclaim.
    let request_cell = Arc::new(GenRequestCell::new());
    let _ = request_cell.close(&mut Vec::new());

    let finish = {
      let services = Arc::clone(&services);
      let closed_returned = Arc::clone(&closed_returned);
      thread::spawn(move || {
        services.close();
        closed_returned.store(true, Ordering::SeqCst);
      })
    };
    let door = {
      let services = Arc::clone(&services);
      let request_cell = Arc::clone(&request_cell);
      thread::spawn(
        move || match services.reserve::<ModelSvc>(Priority::Batch) {
          Ok(started_reserve) => {
            match request_cell.park(
              ParkedRequest::Reserve(started_reserve.reserve),
              Waker::noop().clone(),
            ) {
              Ok(()) => {}
              Err(
                ParkError::Closed(ParkedRequest::Reserve(res), _)
                | ParkError::Occupied(ParkedRequest::Reserve(res), _),
              ) => {
                res.release(&mut Vec::new());
              }
              Err(
                ParkError::Closed(ParkedRequest::Reply(_), _)
                | ParkError::Occupied(ParkedRequest::Reply(_), _),
              ) => {}
            }
          }
          Err(ServiceRefusal::Undeclared | ServiceRefusal::Refused(_)) => {}
        },
      )
    };

    finish.join().unwrap();
    door.join().unwrap();

    assert!(
      !started_after_close.load(Ordering::SeqCst),
      "no reserve is started after ServiceCell::close has returned"
    );
    assert_eq!(
      released.load(Ordering::SeqCst),
      started.load(Ordering::SeqCst),
      "every started reserve met the closed request cell and was let go"
    );
    assert_eq!(
      dropped.load(Ordering::SeqCst),
      1,
      "the service handle was dropped"
    );
    assert!(services.is_closed());
    assert!(request_cell.is_closed());
  });
}

/// Counting waker backed by a loom atomic, for checking that `pass_on` wakes the parked member.
struct CountWaker(Arc<AtomicUsize>);

impl std::task::Wake for CountWaker {
  fn wake(self: std::sync::Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &std::sync::Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// Minimal claim for constructing a `Reach` in the starved-reserve model.
struct DummyClaim;

impl Claim for DummyClaim {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, _outcome: Outcome<(), ()>) {}
}

/// Minimal downstream for constructing a `Reach` in the starved-reserve model.
#[derive(Clone)]
struct DummyDownstream;

impl Downstream<(), ()> for DummyDownstream {
  fn poll_ready(
    &mut self,
    _: &mut Context<'_>,
    _: Parent<'_, ()>,
  ) -> Poll<Result<(), DownstreamClosed<()>>> {
    Poll::Ready(Ok(()))
  }

  fn send(&mut self, _: Parent<'_, ()>, (): ()) -> Result<(), DownstreamClosed<()>> {
    Ok(())
  }

  fn poll_flush(&mut self, _: &mut Context<'_>) -> Poll<()> {
    Poll::Ready(())
  }
}

/// A lane of capacity one; a release grants A's parked request reserve, and A does not poll; the
/// driver's `Reach::pass_on` races A's late poll while B waits behind. The unit is taken once (by
/// A where A's late poll wins, and else by B); where the pass let A's reserve go, A is woken.
#[test]
fn r26_a_grant_that_a_starved_member_keeps() {
  model(|| {
    let (svc_tx, svc_rx) = fairlane::bounded::<u8>(NonZeroUsize::MIN).unwrap();
    assert!(svc_tx.try_send(Single, 0).is_ok());

    let (record, _input) = Record::new();
    let a = MemberWaker::thread();
    let b = MemberWaker::thread();
    let a_reach = Arc::new(Reach::<(), DummyClaim, DummyDownstream>::new(
      Member::new(MemberIndex::new(0), Generation::new(0)),
      std::sync::Arc::clone(&a),
      Arc::new(()),
    ));

    // A's request reserve parks first, and B's behind it; then one release grants A's reserve.
    let mut a_res = svc_tx.reserve_owned(Single);
    assert!(
      Pin::new(&mut a_res)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    let b_waker = Waker::from(std::sync::Arc::clone(&b));
    let mut b_res = svc_tx.reserve_owned(Single);
    assert!(
      Pin::new(&mut b_res)
        .poll(&mut Context::from_waker(&b_waker))
        .is_pending()
    );
    assert!(matches!(svc_rx.try_recv(), Ok(Some(_))));

    let a_wakes = Arc::new(AtomicUsize::new(0));
    let a_parked_waker = Waker::from(std::sync::Arc::new(CountWaker(Arc::clone(&a_wakes))));
    assert!(
      a_reach
        .request()
        .park(
          ParkedRequest::Reserve(ErasedReserve::new(a_res)),
          a_parked_waker,
        )
        .is_ok()
    );

    let granted = Arc::new(AtomicUsize::new(0));
    let a_took = Arc::new(AtomicBool::new(false));
    let polling = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));

    let driver = {
      let a_reach = Arc::clone(&a_reach);
      let record = Arc::clone(&record);
      thread::spawn(move || {
        let mut letting = Letting::default();
        let mut caught = Vec::new();
        a_reach.pass_on(
          &Bare::new(),
          Standing::Parked,
          DummyDownstream::clone,
          &mut OnDriver::<_, _, ()>::new(
            Some(&mut DummyDownstream),
            TeamWords {
              flusher: Waker::noop(),
              record: &record,
              lends: &LateLends::new(),
            },
            &mut letting,
            &mut caught,
          ),
        );
      })
    };
    let late = {
      let a_reach = Arc::clone(&a_reach);
      let granted = Arc::clone(&granted);
      let a_took = Arc::clone(&a_took);
      let polling = Arc::clone(&polling);
      thread::spawn(
        move || -> Option<OwnedPermit<u8, Single, DefaultPolicy<Single>>> {
          polling.store(true, Ordering::SeqCst);
          let permit = match a_reach.request().take() {
            Taken::Held((ParkedRequest::Reserve(mut erased), _)) => {
              let polled = erased
                .as_any_mut()
                .and_then(|any| {
                  any.downcast_mut::<ReserveOwned<u8, Single, DefaultPolicy<Single>>>()
                })
                .map(|res| Pin::new(res).poll(&mut Context::from_waker(Waker::noop())));
              match polled {
                Some(Poll::Ready(Ok(permit))) => {
                  a_took.store(true, Ordering::SeqCst);
                  granted.fetch_add(1, Ordering::SeqCst);
                  Some(permit)
                }
                Some(Poll::Ready(Err(_)) | Poll::Pending) | None => None,
              }
            }
            Taken::Held((ParkedRequest::Reply(_), _)) | Taken::Nothing | Taken::Closed => None,
          };
          polling.store(false, Ordering::SeqCst);
          permit
        },
      )
    };
    let behind = {
      let b = std::sync::Arc::clone(&b);
      let granted = Arc::clone(&granted);
      let done = Arc::clone(&done);
      thread::spawn(
        move || -> Option<OwnedPermit<u8, Single, DefaultPolicy<Single>>> {
          let b_waker = Waker::from(std::sync::Arc::clone(&b));
          let mut held = None;
          loop {
            park(&b);
            if held.is_none()
              && let Poll::Ready(Ok(permit)) =
                Pin::new(&mut b_res).poll(&mut Context::from_waker(&b_waker))
            {
              held = Some(permit);
              granted.fetch_add(1, Ordering::SeqCst);
            }
            if done.load(Ordering::SeqCst) {
              break;
            }
          }
          held
        },
      )
    };

    driver.join().unwrap();
    // Read in this order: B's word, then A's late-poll flag, then the granted count.
    let run = b.run().read();
    let late_polls = polling.load(Ordering::SeqCst);
    let held = granted.load(Ordering::SeqCst);
    let ok = held > 0 || late_polls || run.woken || run.in_poll;

    let _a_permit = late.join().unwrap();
    done.store(true, Ordering::SeqCst);
    Waker::from(std::sync::Arc::clone(&b)).wake();
    let _b_permit = behind.join().unwrap();

    assert!(ok, "the unit is granted to a reserve that nobody polls");
    assert_eq!(
      granted.load(Ordering::SeqCst),
      1,
      "the unit reaches one reserve, once"
    );
    if !a_took.load(Ordering::SeqCst) {
      assert_eq!(
        a_wakes.load(Ordering::SeqCst),
        1,
        "where the pass let A's reserve go, A is woken"
      );
    }
  });
}
