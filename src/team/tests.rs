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

#[cfg(not(loom))]
#[test]
fn public_handles_are_send() {
  use core::{
    marker::PhantomData,
    task::{Context, Poll},
  };

  use crate::{
    Arrival, Build, Claim, Downstream, DownstreamClosed, Event, Fault, Member, Outcome,
    OwnedPermit, Parent, Parts, Permit, Priority, Reorder, Reply, Requests, Returned, Service,
    ServiceReply, ServiceRequests, ShutdownReport, Snapshot, Staffed, Team, Turn, Unbuilt,
    Unstaffed, Work, keyed, pooled,
  };

  fn assert_send<T: Send>() {}
  fn assert_sync<T: Sync>() {}

  struct SendClaim;

  impl Claim for SendClaim {
    type Answer = u64;
    type Fault = &'static str;
    type Origin = u64;

    fn origin(&self) -> u64 {
      0
    }

    fn settle(self, _: Outcome<u64, &'static str>) {}
  }

  struct SendWork;

  impl Work for SendWork {
    type Item = u64;
    type Output = u64;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<&'static str>> {
      Ok(())
    }
  }

  struct SendBuild;

  impl Build for SendBuild {
    type State = SendWork;
    type Error = &'static str;

    fn build(&self, _: Member) -> Result<Self::State, Unbuilt<&'static str>> {
      Ok(SendWork)
    }
  }

  #[derive(Clone)]
  struct SendDownstream;

  impl Downstream<u64, u64> for SendDownstream {
    fn poll_ready(
      &mut self,
      _: &mut Context<'_>,
      _: Parent<'_, u64>,
    ) -> Poll<Result<(), DownstreamClosed<()>>> {
      Poll::Ready(Ok(()))
    }

    fn send(&mut self, _: Parent<'_, u64>, _: u64) -> Result<(), DownstreamClosed<u64>> {
      Ok(())
    }
  }

  #[derive(Clone, Copy)]
  struct SendService;

  impl Service for SendService {
    type Request = u64;
    type Response = u64;
    type Error = &'static str;
    type Fault = &'static str;
    type Lane = Priority;
  }

  fn check_permit(permit: PhantomData<Permit<'_, u64, SendClaim, Priority>>) {
    fn assert_send_of<T: Send>(_: PhantomData<T>) {}

    assert_send_of(permit);
  }

  assert_send::<Team>();
  assert_sync::<Team>();
  assert_send::<pooled::Producer<u64, SendClaim, Priority>>();
  assert_sync::<pooled::Producer<u64, SendClaim, Priority>>();
  // Pipelined teams also hand back `keyed::Producer`.
  assert_send::<keyed::Producer<u64, u64, u64, SendClaim, Priority, keyed::Pull>>();
  assert_sync::<keyed::Producer<u64, u64, u64, SendClaim, Priority, keyed::Pull>>();
  check_permit(PhantomData);
  assert_send::<OwnedPermit<u64, SendClaim, Priority>>();
  assert_send::<Returned<u64, SendClaim>>();
  assert_send::<Requests<u64, u64, &'static str, &'static str, Priority>>();
  assert_sync::<Requests<u64, u64, &'static str, &'static str, Priority>>();
  assert_send::<Reply<u64, &'static str, &'static str>>();
  assert_send::<ServiceRequests<SendService>>();
  assert_sync::<ServiceRequests<SendService>>();
  assert_send::<ServiceReply<SendService>>();
  assert_send::<Reorder<SendDownstream, u64, u64, Arrival>>();
  assert_send::<Staffed<pooled::Producer<u64, SendClaim, Priority>>>();
  assert_send::<Staffed<keyed::Producer<u64, u64, u64, SendClaim, Priority, keyed::Pull>>>();
  assert_send::<Parts<SendBuild, SendDownstream, ()>>();
  assert_send::<Unstaffed<&'static str>>();
  assert_send::<Snapshot>();
  assert_sync::<Snapshot>();
  assert_send::<ShutdownReport>();
  assert_sync::<ShutdownReport>();
  assert_send::<Event>();
  assert_sync::<Event>();

  #[cfg(feature = "replay")]
  {
    assert_send::<crate::replay::Tape>();
    assert_sync::<crate::replay::Tape>();
    assert_send::<crate::replay::Replay>();
    assert_sync::<crate::replay::Replay>();
  }

  #[cfg(feature = "test-util")]
  {
    assert_send::<crate::test_util::Gate>();
    assert_sync::<crate::test_util::Gate>();
    assert_send::<crate::test_util::Stepper>();
    assert_sync::<crate::test_util::Stepper>();
    assert_send::<crate::test_util::Recorder<u64>>();
    assert_sync::<crate::test_util::Recorder<u64>>();
  }
}
