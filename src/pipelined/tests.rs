use std::sync::Arc as StdArc;

use futures_channel::oneshot;

use crate::{
  Member, Priority, Stopping, Team, Unanswered,
  driver::Record,
  entry::{Claimed, Kept},
  fixtures::{
    DropsWith, Ticket,
    keyed::{KeyedStream, Parcel, PipelinedRig, Rig, Window, of},
    table::{A, wake},
  },
  keyed::{Movable, producer::KeyedChannelView},
  pooled::PooledChannelView,
  quarantine::Quarantine,
  sync::Arc,
  table::{Fates, open_from},
  team::ChannelSnapshot,
};

type Stream = KeyedStream<Movable, Window>;

fn made() -> DropsWith {
  DropsWith::new(|| {})
}

fn take(rig: &PipelinedRig<Movable>, stream: &Stream, me: Member) -> (u64, Kept<Parcel, Ticket>) {
  let ticket = stream.asked().expect("the stream asks");
  rig.table.lists.take_back_ask(stream.lane(), ticket);
  let (claimed, wakes) = stream.claim(me, ticket);
  wake(wakes);
  match claimed {
    Claimed::Again(ordinal, kept) => (ordinal, kept),
    Claimed::Take => {
      let (mut popped, mut caught) = (Default::default(), Vec::new());
      stream.queue().pop(&mut popped, &mut caught);
      let kept = open_from(stream, popped.pop().expect("what is counted is there"));
      let at = kept.1.first().expect("its guard knows its place");
      let (placed, wakes) = stream.taken(me, at);
      wake(wakes);
      assert!(placed);
      (at.ordinal, kept)
    }
    Claimed::Stale => panic!("the ticket is the stream's ask"),
  }
}

fn rest(
  stream: &Stream,
  me: Member,
  (ordinal, kept): (u64, Kept<Parcel, Ticket>),
  made: Option<DropsWith>,
) {
  let (left, wakes) = stream.rest(me, ordinal, kept, made.map(Ok));
  wake(wakes);
  assert!(left.is_none());
}

fn team_for(view: StdArc<dyn ChannelSnapshot>) -> Team {
  let (record, _input) = Record::new();
  let quarantine = Arc::new(Quarantine::new(8));
  let (_tx, rx) = oneshot::channel();
  Team::new(record, quarantine, rx, view)
}

#[test]
fn a_snapshot_counts_what_asks_and_what_is_prepared() {
  // Pipelined table with windows of two.
  let mut rig = PipelinedRig::<Movable>::ahead(2);

  // Stream a: one item prepared, one that waits again -> asks (1), prepared 1.
  let (stream_a, _) = rig.item(of(1), 10);
  let item_a0 = take(&rig, &stream_a, A);
  rest(&stream_a, A, item_a0, Some(made()));
  let _ = rig.item(of(1), 11);
  let item_a1 = take(&rig, &stream_a, A);
  rest(&stream_a, A, item_a1, None);

  // Stream b: two prepared, one counted (window full) -> does not ask (0), prepared 2.
  let (stream_b, _) = rig.item(of(2), 20);
  let item_b0 = take(&rig, &stream_b, A);
  rest(&stream_b, A, item_b0, Some(made()));
  let _ = rig.item(of(2), 21);
  let item_b1 = take(&rig, &stream_b, A);
  rest(&stream_b, A, item_b1, Some(made()));
  let _ = rig.item(of(2), 22);

  // Stream c: one counted -> asks (1), prepared 0.
  let _ = rig.item(of(3), 30);

  assert_eq!(rig.table.lists.asked().len(), 2);
  let readings = rig.table.readings();
  assert_eq!(readings.preparable, 2);
  assert_eq!(readings.prepared, 3);

  let piped_view: StdArc<dyn ChannelSnapshot> = StdArc::new(KeyedChannelView::<
    u8,
    u8,
    Parcel,
    Ticket,
    _,
    Priority,
    Window,
  >::new(StdArc::clone(&rig.table)));
  let piped_snap = team_for(piped_view).snapshot();
  assert_eq!(piped_snap.preparable(), 2);
  assert_eq!(piped_snap.prepared(), 3);

  // Close the streams so the window's items do not keep the stream handles in a ring.
  let mut caught = Vec::new();
  let ((), after) = rig.table.act(
    |streams| ((), streams.swept(Unanswered::Stopped(Stopping::Aborting))),
    Fates::Own,
    &mut caught,
  );
  after.let_go(&mut caught);
  rig.round();
  assert!(caught.is_empty());

  // Keyed team snapshot reads 0 and 0.
  let keyed_rig = Rig::<Movable>::with(None, 8);
  let _ = keyed_rig.item(of(1), 1);
  let keyed_view: StdArc<dyn ChannelSnapshot> =
    StdArc::new(
      KeyedChannelView::<u8, u8, Parcel, Ticket, _, Priority>::new(StdArc::clone(&keyed_rig.table)),
    );
  let keyed_snap = team_for(keyed_view).snapshot();
  assert_eq!(keyed_snap.preparable(), 0);
  assert_eq!(keyed_snap.prepared(), 0);

  // Pooled team snapshot reads 0 and 0.
  let pooled_view: StdArc<dyn ChannelSnapshot> =
    StdArc::new(PooledChannelView::<Parcel, Ticket, Priority>::empty());
  let pooled_snap = team_for(pooled_view).snapshot();
  assert_eq!(pooled_snap.preparable(), 0);
  assert_eq!(pooled_snap.prepared(), 0);
}
