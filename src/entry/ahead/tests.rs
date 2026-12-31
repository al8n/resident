use std::sync::Mutex as StdMutex;

use super::*;
use crate::{
  Displacement, OutcomeKind, Stopping,
  after::After,
  entry::CheckedIn,
  envelope::Envelope,
  fact::Fact,
  fixtures::{
    DropsWith, Entry as Logged, Stub, Ticket, keyed::KeyedStream, keyed::Parcel,
    keyed::PipelinedRig, keyed::Window, keyed::answers, keyed::lookup, keyed::of, keyed::room,
    keyed::send, keyed::states_gone, keyed::story, table::A, table::B, table::at, table::lost,
    table::wake,
  },
  heartbeat::Standing,
  keyed::Movable,
  lists::Look,
  member::End,
  table::open_from,
};

mod random;

/// The key of these laws.
const K: u8 = 1;

/// A pipelined team, whose streams' states move.
type Team = PipelinedRig<Movable>;
/// What the parties of a law noted, in order.
type Notes = Arc<StdMutex<Vec<&'static str>>>;

/// What `prepare` made, where nothing is read of it.
fn made() -> DropsWith {
  DropsWith::new(|| {})
}

/// Notes `what` as it runs.
fn noting(notes: &Notes, what: &'static str) -> impl FnOnce() + Send + 'static {
  let notes = Arc::clone(notes);
  move || notes.lock().unwrap().push(what)
}

/// What a caller reads whose item was displaced by `why`.
fn displaced(why: Displacement) -> Option<Result<u64, Unanswered<&'static str>>> {
  Some(Err(Unanswered::Displaced(why)))
}

/// A stream of the team's.
type Stream = KeyedStream<Movable, Window>;

/// `me` takes the item that `stream` asks for, by the entry's own doors.
fn take(stream: &Stream, me: Member) -> (u64, Kept<Parcel, Ticket>) {
  let (claimed, wakes) = stream.claim(me, stream.asked().expect("the stream asks"));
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

/// `me` brings back the item that it took, with what was made of it, where it was prepared; its
/// stream is open.
fn rests(
  stream: &Stream,
  me: Member,
  (ordinal, kept): (u64, Kept<Parcel, Ticket>),
  made: Option<DropsWith>,
) {
  let (left, wakes) = stream.rest(me, ordinal, kept, made.map(Ok));
  wake(wakes);
  assert!(left.is_none());
}

#[test]
fn a_stream_asks_for_an_item_and_for_no_empty_room() {
  let rig = Team::ahead(2);
  let stream = lookup::<Movable, Window>(&rig.table, of(K)).unwrap();
  assert!(stream.asked().is_none());
  send::<Movable, _>(&stream, of(K), 10, &rig.log);
  let ticket = stream.asked().expect("one item is counted");
  let (claimed, wakes) = stream.claim(A, ticket);
  wake(wakes);
  assert!(matches!(claimed, Claimed::Take) && stream.asked().is_none());
  let (mut popped, mut caught) = (Default::default(), Vec::new());
  stream.queue().pop(&mut popped, &mut caught);
  let _kept = open_from(&stream, popped.pop().unwrap());
  let (placed, wakes) = stream.taken(A, at(0, false));
  wake(wakes);
  assert!(placed && stream.asked().is_none());
  rig.item(of(K), 11);
  assert!(stream.asked().is_some());
}

#[test]
fn a_stream_that_changes_hands_is_still_asked_for() {
  let mut rig = Team::ahead(2);
  let (place, _a) = rig.member(A);
  let (stream, _) = rig.item(of(K), 10);
  let ask = stream.asked();
  assert!(ask.is_some());
  assert!(lock(&rig.table.streams).assign(stream.id(), A));
  assert_eq!(lock(&stream.words).member, Some(A));
  assert_eq!(stream.asked(), ask);
  let passed =
    rig.drive(|way, acts| place.pass_on(way, Standing::Woken, |clone| clone.clone(), acts));
  assert_eq!(passed.map(|passed| passed.handed_off()), Some(1));
  assert_eq!(stream.asked(), ask);
  assert!(lock(&rig.table.streams).assign(stream.id(), A));
  rig.reclaimer(&place, lost())();
  assert!(!stream.is_closed() && lock(&stream.words).member.is_none());
  assert_eq!(stream.asked(), ask);
}

#[test]
fn a_closed_stream_asks_for_nobody() {
  let rig = Team::ahead(2);
  let (stream, _) = rig.item(of(K), 10);
  assert_eq!(
    (stream.asked().is_some(), rig.table.lists.preparable()),
    (true, 1)
  );
  assert!(rig.table.give_up(&Arc::new(K), None, &mut Vec::new()));
  assert_eq!((stream.asked(), rig.table.lists.preparable()), (None, 0));
}

#[test]
fn a_graceful_close_offers_what_was_not_counted() {
  let mut rig = Team::ahead(2);
  let stream = lookup::<Movable, Window>(&rig.table, of(K)).unwrap();
  let (ticket, _stub) = Ticket::new(10, &rig.log);
  let envelope = Envelope::new(Parcel::new(10), ticket);
  assert!(
    room::<Movable, Window>(&stream)
      .unwrap()
      .send(envelope)
      .is_ok()
  );
  assert!(stream.asked().is_none());
  rig.close();
  assert!(stream.asked().is_some());
  wake(stream.committed());
}

#[test]
fn a_team_does_not_end_over_what_its_windows_hold() {
  let mut rig = Team::ahead(2);
  let (_place, mut a) = rig.member(A);
  let (stream, stub) = rig.item(of(K), 10);
  let taken = take(&stream, A);
  rests(&stream, A, taken, Some(made()));
  rig.close();
  assert!(!rig.table.lists.has_ended() && stream.prepared() == 1);
  let end = a.run(
    |_| panic!("nothing is left to prepare"),
    |call, _| answers(call),
  );
  assert_eq!(stub.outcome(), Some(Ok(10)));
  assert!(matches!(
    end,
    Some(End::Stated(Fact::Exited {
      stopping: Stopping::Graceful,
      ..
    }))
  ));
}

#[test]
fn a_finish_waits_for_what_its_window_holds() {
  let mut rig = Team::ahead(2);
  let (_place, mut a) = rig.member(A);
  let (stream, _) = rig.item(of(K), 10);
  assert!(a.run(|_| Ok(made()), |call, _| answers(call)).is_none());
  assert_eq!(states_gone(), 0);
  // The stream's state rests, and B prepares its last item as the team stops.
  let (_, last) = rig.item(of(K), 11);
  let taken = take(&stream, B);
  rig.close();
  let parked = a.run(
    |_| panic!("nothing is left to prepare"),
    |_, _| panic!("nothing is prepared"),
  );
  assert!(parked.is_none() && !rig.table.lists.has_ended());
  assert_eq!(states_gone(), 0, "its state stays for its last item");

  rests(&stream, B, taken, Some(made()));
  let end = a.run(
    |_| panic!("nothing is left to prepare"),
    |call, _| answers(call),
  );
  assert!(matches!(end, Some(End::Stated(Fact::Exited { .. }))));
  assert_eq!(last.outcome(), Some(Ok(11)));
  assert_eq!(states_gone(), 1);
}

#[test]
fn a_member_that_leaves_on_its_way_to_an_item_interrupts_its_stream() {
  let mut rig = Team::ahead(2);
  let (place, _a) = rig.member(A);
  let (stream, stub) = rig.item(of(K), 10);
  let Look::Prepare(picked, ticket) = rig.table.lists.look(A).look else {
    panic!("the stream asks");
  };
  let (claimed, wakes) = picked.claim(A, ticket);
  wake(wakes);
  assert!(matches!(claimed, Claimed::Take));
  rig.reclaimer(&place, lost())();
  assert!(stream.is_closed());
  let (placed, wakes) = picked.taken(A, at(0, false));
  wake(wakes);
  assert!(!placed);
  drop(rig.round());
  assert!(matches!(
    stub.outcome(),
    Some(Err(Unanswered::Displaced(Displacement::Lost(_))))
  ));
}

#[test]
fn an_item_ends_its_stream_only_from_its_advance() {
  let mut rig = Team::ahead(2);
  let (_place, _a) = rig.member(A);
  let (stream, _) = rig.item(of(K), 10);
  rig.item(of(K).ending(), 11);
  assert!(lock(&rig.table.streams).assign(stream.id(), A));
  let first = take(&stream, A);
  let second = take(&stream, B);
  rests(&stream, A, first, Some(made()));
  let front = |ordinal: u64| {
    let (ticket, _) = stream.listing().expect("its front is ready");
    let (checked, front, wakes) = stream.front(A, ticket);
    wake(wakes);
    assert!(matches!(checked, Checked::Work(_)));
    let (kept, _) = front.expect("a front");
    assert_eq!(kept.1.first().unwrap().ordinal, ordinal);
    kept
  };
  let zero = front(0);
  lock(&stream.words).pending += 2;
  assert_eq!(stream.settles(at(1, true), OutcomeKind::Blamed, true), None);
  rests(&stream, B, second, Some(made()));
  wake(match stream.check_in(A, None, false) {
    CheckedIn::Open(wakes) => wakes,
    CheckedIn::Closed { .. } => panic!("the stream is open"),
  });
  let one = front(1);
  assert_eq!(
    stream.settles(at(1, true), OutcomeKind::Answered, true),
    Some((true, Some(A)))
  );
  drop((zero, one));
}

#[test]
fn a_close_hands_out_a_window_in_its_streams_order() {
  let mut rig = Team::ahead(4);
  let (stream, zeroth) = rig.item(of(K), 10);
  let stubs: Vec<Arc<Stub>> = [11, 12, 13].map(|id| rig.item(of(K), id).1).into();
  let gone: Notes = Notes::default();
  let (zero, one, two, three) = (
    take(&stream, A),
    take(&stream, A),
    take(&stream, A),
    take(&stream, B),
  );
  rests(&stream, A, zero, Some(made()));
  rests(&stream, A, one, Some(DropsWith::new(noting(&gone, "one"))));
  rests(&stream, A, two, None);
  let four = rig.item(of(K), 14).1;
  lock(&stream.words).member = Some(A);
  let (ticket, _) = stream.listing().expect("its front is ready");
  let (_, front, wakes) = stream.front(A, ticket);
  wake(wakes);
  let ((_item, zero, _origin), _) = front.expect("a front");
  assert!(rig.table.give_up(&Arc::new(K), None, &mut Vec::new()));
  assert_eq!(rig.lends.claims_waiting(), 3);
  let (ordinal, kept) = three;
  let (left, wakes) = stream.rest(
    B,
    ordinal,
    kept,
    Some(Ok(DropsWith::new(noting(&gone, "three")))),
  );
  let (kept, value) = left.expect("a closed stream takes nothing in");
  let mut after = After::default();
  rig
    .table
    .hand_over(&stream, kept, wakes, &mut after, &mut Vec::new());
  drop(value);
  assert_eq!(rig.lends.claims_waiting(), 4);
  drop(rig.round());
  drop(after);
  let mut went = gone.lock().unwrap().clone();
  went.sort_unstable();
  assert_eq!(went, ["one", "three"]);
  let settled: Vec<u64> = story(&rig.log)
    .iter()
    .filter_map(|entry| match entry {
      Logged::Settled(id, OutcomeKind::Displaced) => Some(*id),
      _ => None,
    })
    .collect();
  assert_eq!(settled, [11, 12, 14, 13]);
  for stub in stubs.iter().chain([&four]) {
    assert_eq!(stub.outcome(), displaced(Displacement::GivenUp));
  }
  assert_eq!(zeroth.outcome(), None);
  zero.settle(
    crate::Outcome::Answered(10),
    &crate::team::Tally::new(),
    &mut Vec::new(),
  );
  assert_eq!(zeroth.outcome(), Some(Ok(10)));
}

#[test]
fn nothing_of_a_callers_goes_under_a_streams_lock() {
  // A lift: item 10 rests, and the stream is given up. A rest that is refused: the same, inside its
  // `prepare`.
  for refused in [false, true] {
    let mut rig = Team::ahead(2);
    let (_place, mut a) = rig.member(A);
    let stream = lookup::<Movable, Window>(&rig.table, of(K)).unwrap();
    // Noted here, and asserted behind the act: an assertion inside a drop would end the process.
    let free = Arc::new(StdMutex::new(Vec::new()));
    let reads = |what: &'static str| {
      let (stream, free) = (Arc::clone(&stream), Arc::clone(&free));
      move || {
        let is_free = stream.words.try_lock().is_ok();
        free.lock().unwrap().push((what, is_free));
      }
    };
    let (ticket, stub) = Ticket::new(10, &rig.log);
    stub.in_settle(reads("claim"));
    let item = Parcel::new(10).whose_drop(reads("item"));
    let envelope = Envelope::new(item, ticket);
    assert!(
      room::<Movable, Window>(&stream)
        .unwrap()
        .send(envelope)
        .is_ok()
    );
    wake(stream.committed());
    let table = Arc::clone(&rig.table);
    if refused {
      let parked = a.run(
        |_| {
          assert!(table.give_up(&Arc::new(K), None, &mut Vec::new()));
          Ok(DropsWith::new(reads("made")))
        },
        |_, _| panic!("the stream was given up"),
      );
      assert!(parked.is_none());
    } else {
      let taken = take(&stream, A);
      rests(&stream, A, taken, Some(DropsWith::new(reads("made"))));
      assert!(table.give_up(&Arc::new(K), None, &mut Vec::new()));
      drop(rig.round());
    }
    let mut read = free.lock().unwrap().clone();
    read.sort_unstable();
    assert_eq!(
      read,
      [("claim", true), ("item", true), ("made", true)],
      "refused: {refused}"
    );
  }
}
