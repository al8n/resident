use std::sync::atomic::{AtomicUsize, Ordering};

use typenum::Unsigned;

use super::*;
use crate::{
  Fault, Outcome, OutcomeKind, Priority, Turn, Work,
  catch::message,
  claim::{Claims, Guarded},
  ledger::LostBatch,
};

type Bands = Band<Priority>;

const BANDS: [Bands; 4] = [
  Band::Wake,
  Band::Suspect,
  Band::Work(Priority::Interactive),
  Band::Work(Priority::Batch),
];

#[test]
fn the_two_bands_come_first() {
  assert_eq!(<<Bands as Lane>::N as Unsigned>::USIZE, 4);
  for (index, band) in BANDS.into_iter().enumerate() {
    assert_eq!(band.index(), index);
    assert_eq!(Bands::from_index(index), Some(band));
  }
  assert_eq!(Bands::from_index(4), None);
}

#[test]
fn a_band_is_named_and_is_express_as_the_contract_says() {
  assert_eq!(
    BANDS.map(Bands::as_str),
    ["wake", "suspect", "interactive", "batch"]
  );
  assert_eq!(BANDS.map(Bands::is_express), [true, true, false, false]);
}

#[test]
fn the_callers_express_lane_stays_express() {
  #[derive(Debug, Clone, Copy, PartialEq, Eq)]
  enum Urgent {
    Now,
    Later,
  }

  impl Lane for Urgent {
    type N = typenum::U2;

    fn index(self) -> usize {
      self as usize
    }

    fn from_index(index: usize) -> Option<Self> {
      [Self::Now, Self::Later].get(index).copied()
    }

    fn as_str(self) -> &'static str {
      match self {
        Self::Now => "now",
        Self::Later => "later",
      }
    }

    fn is_express(self) -> bool {
      matches!(self, Self::Now)
    }
  }

  assert!(Band::Work(Urgent::Now).is_express());
  assert!(!Band::Work(Urgent::Later).is_express());
  assert_eq!(Band::Work(Urgent::Later).index(), 3);
  assert_eq!(
    Band::<Urgent>::from_index(3),
    Some(Band::Work(Urgent::Later))
  );
}

/// The name of each outcome a claim was settled with, in order.
type Log = std::sync::Arc<std::sync::Mutex<Vec<OutcomeKind>>>;

/// A claim that keeps the name of each outcome it is settled with, and whose `settle` panics where
/// it is asked to.
struct Counted {
  log: Log,
  panics: bool,
}

impl Claim for Counted {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {}

  fn settle(self, outcome: Outcome<(), ()>) {
    self.log.lock().unwrap().push(outcome.kind());
    if self.panics {
      panic!("a settle that panics");
    }
  }
}

/// A payload whose drop panics where it is asked to, and never in a drop that an unwind runs.
struct Payload {
  panics: bool,
}

impl Drop for Payload {
  fn drop(&mut self) {
    if self.panics && !std::thread::panicking() {
      panic!("a payload whose drop panics");
    }
  }
}

type Queued = Envelope<Payload, Counted>;

const CAPACITY: NonZeroUsize = NonZeroUsize::MIN.saturating_add(3);

/// A fresh item's envelope, whose payload's drop and whose claim's `settle` each panic where they
/// are asked to; and its claim's log.
fn envelope(payload_panics: bool, settle_panics: bool) -> (Queued, Log) {
  let log = Log::default();
  let claim = Counted {
    log: Log::clone(&log),
    panics: settle_panics,
  };
  let payload = Payload {
    panics: payload_panics,
  };
  (Envelope::new(payload, claim), log)
}

fn names(log: &Log) -> Vec<OutcomeKind> {
  log.lock().unwrap().clone()
}

/// Queues `envelopes` in a real channel, in their order, and drops its last receiver under a
/// catch, its sender still alive: that drop is what lets the queued envelopes go. It answers
/// whether that drop returned.
fn teardown(envelopes: impl IntoIterator<Item = Queued>) -> bool {
  let (tx, rx) = fairlane::bounded::<Queued>(CAPACITY).expect("a capacity of four is held");
  for envelope in envelopes {
    assert!(tx.try_send(fairlane::Single, envelope).is_ok());
  }
  let returned = catch_unwind(AssertUnwindSafe(move || drop(rx))).is_ok();
  drop(tx);
  returned
}

#[test]
fn p35_a_teardown_with_envelopes_queued_returns() {
  let (first, first_log) = envelope(true, false);
  let (second, second_log) = envelope(false, true);
  let (third, third_log) = envelope(false, false);
  assert!(teardown([first, second, third]));
  assert_eq!(names(&first_log), [OutcomeKind::Dropped]);
  assert_eq!(names(&second_log), [OutcomeKind::Dropped]);
  assert_eq!(names(&third_log), [OutcomeKind::Dropped]);
}

#[test]
fn p35_one_envelope_whose_payload_panics_leaves_the_teardown_whole() {
  let (only, log) = envelope(true, false);
  assert!(teardown([only]));
  assert_eq!(names(&log), [OutcomeKind::Dropped]);
}

/// What a send whose claim's `origin` panicked let go: its item's drops, its claim's, and the
/// claim's settlements.
#[derive(Default)]
struct LetGo {
  items: AtomicUsize,
  claims: AtomicUsize,
  settled: AtomicUsize,
  /// The drops, of the item or of the claim, that ran while the thread was unwinding.
  dropped_unwinding: AtomicUsize,
}

/// An item whose drop panics; a drop that an unwind runs never panics, and is counted.
struct Heavy(std::sync::Arc<LetGo>);

impl Drop for Heavy {
  fn drop(&mut self) {
    self.0.items.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("an item whose drop panics");
    }
  }
}

/// A claim whose `origin` panics, and whose drop panics; a drop that an unwind runs never panics,
/// and is counted.
struct Unfiled(std::sync::Arc<LetGo>);

impl Claim for Unfiled {
  type Answer = ();
  type Fault = ();
  type Origin = ();

  fn origin(&self) {
    panic!("an origin that panics");
  }

  fn settle(self, _: Outcome<(), ()>) {
    self.0.settled.fetch_add(1, Ordering::SeqCst);
  }
}

impl Drop for Unfiled {
  fn drop(&mut self) {
    self.0.claims.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("a claim whose drop panics");
    }
  }
}

#[test]
fn an_envelope_whose_origin_panics_goes_on_once_its_item_is_let_go() {
  let counts = std::sync::Arc::new(LetGo::default());
  let item = Heavy(std::sync::Arc::clone(&counts));
  let claim = Unfiled(std::sync::Arc::clone(&counts));
  let unwound = catch_unwind(AssertUnwindSafe(move || drop(Envelope::new(item, claim))));
  let payload = unwound.expect_err("an origin that panics unwinds its sender's call");
  // The panic is the origin's own: the drops of the item and the claim, which panic too, were
  // each caught.
  assert_eq!(message(&*payload).as_str(), "an origin that panics");
  dispose(payload);
  assert_eq!(counts.items.load(Ordering::SeqCst), 1);
  assert_eq!(counts.claims.load(Ordering::SeqCst), 1);
  assert_eq!(counts.settled.load(Ordering::SeqCst), 0);
  // Both were let go before the panic went on: the unwind dropped nothing.
  assert_eq!(counts.dropped_unwinding.load(Ordering::SeqCst), 0);
}

/// Compiles where `C` can be shared between threads, and `E` sent to one.
fn shared_and_sent<C: Send + Sync, E: Send>() {}

#[test]
fn the_claims_are_shared_and_an_envelope_of_a_send_payload_is_sent() {
  shared_and_sent::<Claims<Counted>, Queued>();
}

/// A body that is never called: the law below reads its turn's type alone.
struct Unworked;

impl Work for Unworked {
  type Item = u32;
  type Output = ();
  type Answer = ();
  type Fault = ();
  type Stream = ();

  fn work(&mut self, _: &mut (), _: &mut Turn<'_, Self>) -> Result<(), Fault<()>> {
    Ok(())
  }
}

/// Compiles where `T` can be sent to another thread.
fn sent<T: Send>() {}

#[test]
fn a_turn_of_items_that_are_sync_is_sent() {
  sent::<Turn<'_, Unworked>>();
}

/// A message of a channel of the tests' own: a numbered item, and its claim.
type Message = Banded<u32, Counted, Priority>;

/// A pooled team of `width` members over the crate's two lanes, each of which holds four items;
/// the batch lane's batch cap is `batch`.
fn resolved(width: usize, batch: usize) -> Resolved<Priority> {
  let at_least_one = |n: usize| NonZeroUsize::new(n).expect("a count of at least one");
  let team = TeamOptions::new(
    "decode",
    crate::Width::Fixed(at_least_one(width)),
    Limit::Unlimited,
    Limit::Unlimited,
  );
  Options::new(
    team,
    fairlane::Options::from_fn(|_| LaneOptions::new(CAPACITY)),
  )
  .with_batch(Priority::Batch, at_least_one(batch))
  .resolve(&Machine::with_cores(NonZeroUsize::MIN))
  .expect("the team resolves")
}

/// The team's channel, as `resolved` made its lanes.
fn channel(
  resolved: &Resolved<Priority>,
) -> (Sender<Message, Bands>, fairlane::Receiver<Message, Bands>) {
  fairlane::channel(resolved.bands().clone()).expect("a resolved team's channel is made")
}

/// A claim of the tests' own, whose `settle` does not panic.
fn counted() -> Counted {
  Counted {
    log: Log::default(),
    panics: false,
  }
}

/// A suspect's envelope of the item `item`, of one lost batch of its own.
fn suspect(item: u32) -> Envelope<u32, Counted> {
  let member = crate::Member::new(crate::MemberIndex::new(0), crate::Generation::new(0));
  Envelope::suspect(
    item,
    Guarded::new(counted()),
    (),
    Arc::new(LostBatch::new(member)),
  )
}

/// An owned permit of `lane`, where it has room now.
fn owned(
  tx: &Sender<Message, Bands>,
  lane: Bands,
) -> OwnedPermit<Message, Bands, fairlane::DefaultPolicy<Bands>> {
  let mut reserve = tx.reserve_owned(lane);
  let polled = core::pin::Pin::new(&mut reserve).poll(&mut core::task::Context::from_waker(
    core::task::Waker::noop(),
  ));
  match polled {
    core::task::Poll::Ready(Ok(permit)) => permit,
    core::task::Poll::Ready(Err(_)) | core::task::Poll::Pending => {
      panic!("the lane has room for an owned permit")
    }
  }
}

/// The band each message left the channel from, and the lane it names, in order.
fn bands(batch: &[fairlane::Received<Message, Bands>]) -> Vec<(Bands, Option<Priority>)> {
  batch
    .iter()
    .map(|received| {
      let named = match received.item() {
        Banded::Work(lane, _) => Some(*lane),
        Banded::Suspect(_) | Banded::Wake => None,
      };
      (received.lane(), named)
    })
    .collect()
}

#[test]
fn a_members_quota_takes_a_suspect_alone() {
  let resolved = resolved(1, 2);
  let (tx, rx) = channel(&resolved);
  for item in [1, 2] {
    let permit = tx
      .try_reserve(Band::Work(Priority::Batch))
      .expect("the lane has room");
    assert!(send(permit, Envelope::new(item, counted())).is_ok());
  }
  assert!(resend(&tx, suspect(3)).is_ok());

  let quota = resolved.quota();
  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, &quota), Ok(1));
  assert_eq!(bands(&batch), [(Band::Suspect, None)]);
  batch.clear();
  assert_eq!(rx.try_recv_many(&mut batch, &quota), Ok(2));
  let batch_lane = (Band::Work(Priority::Batch), Some(Priority::Batch));
  assert_eq!(bands(&batch), [batch_lane, batch_lane]);
}

#[test]
fn a_send_names_its_permits_lane() {
  let resolved = resolved(1, 4);
  let (tx, rx) = channel(&resolved);
  let permit = tx
    .try_reserve(Band::Work(Priority::Interactive))
    .expect("the lane has room");
  assert!(send(permit, Envelope::new(1, counted())).is_ok());
  let permit = owned(&tx, Band::Work(Priority::Batch));
  assert!(send_owned(permit, Envelope::new(2, counted())).is_ok());

  // A permit of one of the team's own bands is no door for an item: its envelope comes back.
  let permit = tx.try_reserve(Band::Suspect).expect("the band has room");
  assert!(send(permit, Envelope::new(3, counted())).is_err());
  let permit = owned(&tx, Band::Wake);
  assert!(send_owned(permit, Envelope::new(4, counted())).is_err());

  let mut batch = Vec::new();
  assert_eq!(rx.try_recv_many(&mut batch, Quota::up_to(8)), Ok(2));
  assert_eq!(
    bands(&batch),
    [
      (
        Band::Work(Priority::Interactive),
        Some(Priority::Interactive)
      ),
      (Band::Work(Priority::Batch), Some(Priority::Batch)),
    ]
  );
}

/// A message names the band it goes to, for each of the caller's lanes too.
#[test]
fn a_message_names_its_own_band() {
  assert_eq!(Message::Suspect(suspect(1)).lane(), Band::Suspect);
  assert_eq!(Message::Wake.lane(), Band::Wake);
  for lane in [Priority::Interactive, Priority::Batch] {
    let message = Message::Work(lane, Envelope::new(1, counted()));
    assert_eq!(message.lane(), Band::Work(lane));
  }
}

std::thread_local! {
  /// Whether the two lanes of `Turned` have changed places, on this thread.
  static TURNED: core::cell::Cell<bool> = const { core::cell::Cell::new(false) };
}

/// A vocabulary that breaks `Lane`'s contract: once it is turned, each lane answers the other's
/// index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Turned {
  First,
  Second,
}

impl Lane for Turned {
  type N = typenum::U2;

  fn index(self) -> usize {
    (self as usize) ^ usize::from(TURNED.get())
  }

  fn from_index(index: usize) -> Option<Self> {
    [Self::First, Self::Second].get(index).copied()
  }

  fn as_str(self) -> &'static str {
    match self {
      Self::First => "first",
      Self::Second => "second",
    }
  }
}

/// A vocabulary that answers another index at the send than at the reserve: the item and its claim
/// come back, the observer hears of one defect, and the permit's room goes back.
#[test]
fn a_message_of_another_lane_is_a_defect() {
  let one = NonZeroUsize::MIN;
  let team = TeamOptions::new(
    "decode",
    crate::Width::Fixed(one),
    Limit::Unlimited,
    Limit::Unlimited,
  );
  let resolved =
    Options::<Turned>::new(team, fairlane::Options::from_fn(|_| LaneOptions::new(one)))
      .resolve(&Machine::with_cores(one))
      .expect("the team resolves");
  for owning in [false, true] {
    let (tx, _rx) =
      fairlane::channel::<Banded<u32, Counted, Turned>, Band<Turned>>(resolved.bands().clone())
        .expect("a resolved team's channel is made");
    let (record, input) = Record::new();
    let hears = std::sync::Arc::new(Hears::default());
    let observer: std::sync::Arc<dyn Observer> = hears.clone();
    let inlet = Arc::new(Inlet::new(
      tx,
      record,
      Arc::new(Quarantine::new(8)),
      |_| None,
      observer,
    ));
    let log = Log::default();
    let claim = Counted {
      log: Log::clone(&log),
      panics: false,
    };

    let sent = if owning {
      let mut reserve = core::pin::pin!(Inlet::reserve_owned(&inlet, Turned::First, input));
      let mut cx = core::task::Context::from_waker(core::task::Waker::noop());
      let core::task::Poll::Ready(Ok(permit)) = reserve.as_mut().poll(&mut cx) else {
        panic!("the lane has room for an owned permit");
      };
      TURNED.set(true);
      permit.send(1, claim)
    } else {
      let permit = inlet
        .try_reserve(Turned::First)
        .expect("the lane has room for a permit");
      TURNED.set(true);
      inlet.send(permit, 1, claim)
    };
    TURNED.set(false);

    let Err(returned) = sent else {
      panic!("a message of another lane is sent into none");
    };
    assert_eq!(*returned.item(), 1);
    assert!(names(&log).is_empty());
    assert!(matches!(
      returned.refused(),
      Refused::Stopped(Stopping::Aborting)
    ));
    assert_eq!(
      *hears.0.lock().unwrap(),
      [Event::Defect(Defect::new(WRONG_LANE))]
    );
    // The lane holds one item: its room went back.
    assert!(inlet.try_reserve(Turned::First).is_ok());
  }
}

#[test]
fn a_resend_says_whether_its_lane_was_full() {
  // A team of one member whose ceilings are one: its suspects band holds one suspect.
  let resolved = resolved(1, 1);
  let (tx, rx) = channel(&resolved);
  let suspects: Box<dyn Suspects<u32, Counted> + Send> = Box::new(tx.clone());
  assert!(suspects.resend(suspect(1)).is_ok());
  let full = suspects
    .resend(suspect(2))
    .expect_err("the suspects band holds one");
  assert!(full.full);

  let (tx, _rx) = channel(&resolved);
  assert!(tx.close());
  let closed = resend(&tx, suspect(3)).expect_err("the channel is closed");
  assert!(!closed.full);
  drop(rx);
}

/// A waker that panics where it is woken.
struct WakePanics;

impl std::task::Wake for WakePanics {
  fn wake(self: std::sync::Arc<Self>) {
    panic!("a waker that panics");
  }
}

/// A permit of the suspects band, which `send`, or `send_owned`, refuses.
enum Stray<'a> {
  Borrowed(Permit<'a, Message, Bands, fairlane::DefaultPolicy<Bands>>),
  Owned(OwnedPermit<Message, Bands, fairlane::DefaultPolicy<Bands>>),
}

#[test]
fn a_permit_of_another_band_hands_its_envelope_back_whole() {
  for owning in [false, true] {
    // The suspects band holds four: a permit that no item is sent through holds one, and three
    // more hold the rest.
    let resolved = resolved(1, 4);
    let (tx, _rx) = channel(&resolved);
    let log = Log::default();
    let claim = Counted {
      log: Log::clone(&log),
      panics: false,
    };
    let envelope = Envelope::new(1, claim);
    let stray = if owning {
      Stray::Owned(owned(&tx, Band::Suspect))
    } else {
      Stray::Borrowed(tx.try_reserve(Band::Suspect).expect("the band has room"))
    };
    let full: Vec<_> = (0..3)
      .map(|_| tx.try_reserve(Band::Suspect).expect("the band has room"))
      .collect();
    // A reserve waits in the band's line with a waker that panics: the room that the stray
    // permit's drop gives back is granted to it, and its waker is woken.
    let mut waiting = tx.reserve(Band::Suspect);
    let panics = core::task::Waker::from(std::sync::Arc::new(WakePanics));
    let polled =
      core::pin::Pin::new(&mut waiting).poll(&mut core::task::Context::from_waker(&panics));
    assert!(polled.is_pending());

    let sent = catch_unwind(AssertUnwindSafe(move || match stray {
      Stray::Borrowed(permit) => send(permit, envelope),
      Stray::Owned(permit) => send_owned(permit, envelope),
    }));
    // Nothing unwound, and the envelope came back whole, its claim unsettled.
    let Ok(Err(Barred::Closed(envelope))) = sent else {
      panic!("a permit of another band hands its envelope back, and does not unwind");
    };
    let (item, guard, ()) = envelope.open();
    assert_eq!(item, 1);
    let _ = guard.into_claim(&mut Vec::new());
    assert!(names(&log).is_empty());
    // The room went to the reserve in line.
    let polled = core::pin::Pin::new(&mut waiting).poll(&mut core::task::Context::from_waker(
      core::task::Waker::noop(),
    ));
    assert!(polled.is_ready());
    drop(full);
  }
}

/// A work permit of the batch lane: borrowed from its sender, or owning its channel.
enum Granted<'a> {
  Borrowed(Permit<'a, Message, Bands, fairlane::DefaultPolicy<Bands>>),
  Owned(OwnedPermit<Message, Bands, fairlane::DefaultPolicy<Bands>>),
}

#[test]
fn a_work_send_whose_receivers_waker_panics_answers_ok_with_its_item_queued_once() {
  for owning in [false, true] {
    let resolved = resolved(1, 4);
    let (tx, rx) = channel(&resolved);
    let log = Log::default();
    let claim = Counted {
      log: Log::clone(&log),
      panics: false,
    };
    let envelope = Envelope::new(1, claim);
    let permit = if owning {
      Granted::Owned(owned(&tx, Band::Work(Priority::Batch)))
    } else {
      Granted::Borrowed(
        tx.try_reserve(Band::Work(Priority::Batch))
          .expect("the lane has room"),
      )
    };
    // A receive waits with a waker that panics: the send gives it the lane's notice once the item
    // is committed, and wakes it.
    let mut waiting = rx.recv();
    let panics = core::task::Waker::from(std::sync::Arc::new(WakePanics));
    let polled =
      core::pin::Pin::new(&mut waiting).poll(&mut core::task::Context::from_waker(&panics));
    assert!(polled.is_pending());

    let sent = catch_unwind(AssertUnwindSafe(move || match permit {
      Granted::Borrowed(permit) => send(permit, envelope),
      Granted::Owned(permit) => send_owned(permit, envelope),
    }));
    // Nothing unwound, and the send answered `Ok`.
    assert!(matches!(sent, Ok(Ok(()))));
    // The woken receive takes the one envelope, and none is left behind it.
    let polled = core::pin::Pin::new(&mut waiting).poll(&mut core::task::Context::from_waker(
      core::task::Waker::noop(),
    ));
    let core::task::Poll::Ready(Ok(received)) = polled else {
      panic!("the woken receive takes the item");
    };
    let mut batch = Vec::new();
    assert_eq!(rx.try_recv_many(&mut batch, resolved.quota()), Ok(0));
    let Banded::Work(Priority::Batch, envelope) = received.into_item() else {
      panic!("the item was sent through its permit's lane");
    };
    let (item, guard, ()) = envelope.open();
    assert_eq!(item, 1);
    let _ = guard.into_claim(&mut Vec::new());
    assert!(names(&log).is_empty());
  }
}

#[test]
fn a_cap_is_read_by_the_take_after_its_set() {
  let resolved = crate::fixtures::resolved(1, 4);
  let caps = Caps::new(&resolved);
  let mut quota = LiveQuota::new(&caps);
  assert_eq!(*quota.take(&caps).1, resolved.quota());
  // A take with no set between keeps the quota it made.
  let version = quota.version;
  assert_eq!(*quota.take(&caps).1, resolved.quota());
  assert_eq!(quota.version, version);

  // The quota made before the set is made again at the next take, with the new cap.
  let two = NonZeroUsize::new(2).expect("two");
  caps.set(Priority::Batch, two);
  let expected = quota_over(&PerLane::from_fn(|lane| match lane {
    Priority::Batch => two,
    Priority::Interactive => resolved.batch(Priority::Interactive),
  }));
  assert_ne!(expected, resolved.quota());
  assert_eq!(*quota.take(&caps).1, expected);
  assert_ne!(quota.version, version);

  // A quota made after the set has that cap.
  assert_eq!(*LiveQuota::new(&caps).take(&caps).1, expected);
}

/// What a test's observer heard.
#[derive(Default)]
struct Hears(std::sync::Mutex<Vec<Event>>);

impl Hears {
  /// The calls that each `CallbackPanicked` it heard names.
  fn panicked(&self) -> Vec<CallbackKind> {
    self
      .0
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner)
      .iter()
      .filter_map(|event| match event {
        Event::CallbackPanicked(panicked) => Some(panicked.call()),
        _ => None,
      })
      .collect()
  }
}

impl Observer for Hears {
  fn observe(&self, event: &Event) {
    self
      .0
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner)
      .push(event.clone());
  }
}

type Tested = Inlet<
  crate::fixtures::Item,
  crate::fixtures::Ticket,
  Priority,
  fairlane::DefaultPolicy<Band<Priority>>,
>;

/// A team's inlet over a channel of the tests', with its receiver; its record, and the team's first
/// token of input; its quarantine, which keeps eight fingerprints; and what its observer heard.
struct Inleted {
  inlet: Tested,
  rx: crate::fixtures::Rx,
  record: Arc<Record>,
  input: crate::record::Counted,
  quarantine: Arc<Quarantine>,
  hears: std::sync::Arc<Hears>,
}

fn inleted() -> Inleted {
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let (record, input) = Record::new();
  let quarantine = Arc::new(Quarantine::new(8));
  let hears = std::sync::Arc::new(Hears::default());
  let observer: std::sync::Arc<dyn Observer> = hears.clone();
  let inlet = Inlet::new(
    tx,
    Arc::clone(&record),
    Arc::clone(&quarantine),
    crate::fixtures::fingerprint,
    observer,
  );
  Inleted {
    inlet,
    rx,
    record,
    input,
    quarantine,
    hears,
  }
}

/// How many messages wait in the channel of `rx`, taken out.
fn queued(rx: &crate::fixtures::Rx) -> usize {
  let mut batch = Vec::new();
  let taken = rx.try_recv_many(&mut batch, Quota::up_to(16)).unwrap_or(0);
  assert_eq!(taken, batch.len());
  taken
}

/// A loss of the tests'.
fn blamed() -> Loss {
  Loss::new(
    packvec::Utf8Bytes::from(crate::fixtures::LABEL),
    crate::Member::new(crate::MemberIndex::new(0), crate::Generation::new(0)),
    crate::LossKind::Panicked,
    1,
    packvec::Utf8Bytes::from("a loss"),
  )
}

#[test]
fn a_send_into_a_refusing_team_hands_back_the_item_and_the_claim() {
  let Inleted { inlet, rx, .. } = inleted();
  let log = crate::fixtures::Log::default();
  let (ticket, stub) = crate::fixtures::Ticket::new(7, &log);
  let permit = inlet
    .try_reserve(Priority::Batch)
    .expect("the lane has room");
  inlet.refuse(Unanswered::Stopped(Stopping::Graceful));
  inlet.close(&mut Vec::new());

  match inlet.send(permit, crate::fixtures::Item::new(7), ticket) {
    Err(returned) if matches!(returned.refused(), Refused::Stopped(Stopping::Graceful)) => {
      let (item, claim, _) = returned.into_parts();
      assert_eq!(item.id, 7);
      drop(claim);
    }
    other => panic!("the item and its claim come back with the refusal: {other:?}"),
  }
  // The claim came back unsettled, and nothing was queued.
  assert_eq!(stub.outcome(), None);
  assert_eq!(queued(&rx), 0);
  // A reserve after the refusal is refused at once.
  assert!(matches!(
    inlet.try_reserve(Priority::Batch),
    Err(TryRefused::Refused(Refused::Stopped(Stopping::Graceful)))
  ));
}

#[test]
fn a_quarantined_item_is_refused_at_the_send() {
  let Inleted {
    inlet,
    rx,
    quarantine,
    ..
  } = inleted();
  let log = crate::fixtures::Log::default();
  quarantine.add(Fingerprint::new([3; 32]), blamed());

  let (ticket, stub) = crate::fixtures::Ticket::new(1, &log);
  let permit = inlet
    .try_reserve(Priority::Batch)
    .expect("the lane has room");
  let item = crate::fixtures::Item::new(1).with_fingerprint(3);
  match inlet.send(permit, item, ticket) {
    Err(returned) => match returned.refused() {
      Refused::Quarantined(loss) => assert_eq!(*loss, blamed()),
      other => panic!("a quarantined item is refused: {other:?}"),
    },
    other => panic!("a quarantined item is refused: {other:?}"),
  }
  assert_eq!(stub.outcome(), None);
  assert_eq!(queued(&rx), 0);

  // An item of another fingerprint goes in.
  let (ticket, _stub) = crate::fixtures::Ticket::new(2, &log);
  let permit = inlet
    .try_reserve(Priority::Batch)
    .expect("the room was given back");
  let item = crate::fixtures::Item::new(2).with_fingerprint(4);
  assert!(inlet.send(permit, item, ticket).is_ok());
  assert_eq!(queued(&rx), 1);
}

#[test]
fn a_fingerprint_that_panics_at_a_send_refuses_nothing() {
  let Inleted {
    inlet,
    rx,
    quarantine,
    hears,
    ..
  } = inleted();
  let log = crate::fixtures::Log::default();
  quarantine.add(Fingerprint::new([3; 32]), blamed());

  let (ticket, _stub) = crate::fixtures::Ticket::new(1, &log);
  let permit = inlet
    .try_reserve(Priority::Batch)
    .expect("the lane has room");
  let item = crate::fixtures::Item::new(1).whose_fingerprint_panics();
  assert!(inlet.send(permit, item, ticket).is_ok());
  assert_eq!(queued(&rx), 1);
  assert_eq!(hears.panicked(), [CallbackKind::Fingerprint]);
}

#[test]
fn a_close_records_a_refusal_where_none_stands() {
  let Inleted { inlet, record, .. } = inleted();
  assert!(!record.is_refusing());
  inlet.close(&mut Vec::new());
  assert!(record.is_refusing());
  assert_eq!(
    record.refusal(),
    Some(Unanswered::Stopped(Stopping::Aborting))
  );
  assert!(matches!(
    inlet.try_reserve(Priority::Batch),
    Err(TryRefused::Refused(Refused::Stopped(Stopping::Aborting)))
  ));

  // A refusal recorded before the close stands.
  let Inleted { inlet, record, .. } = inleted();
  inlet.refuse(Unanswered::Stopped(Stopping::Graceful));
  inlet.close(&mut Vec::new());
  assert_eq!(
    record.refusal(),
    Some(Unanswered::Stopped(Stopping::Graceful))
  );
}

#[test]
fn an_owned_permit_sends_and_then_lets_its_token_go() {
  let Inleted {
    inlet,
    rx,
    record,
    input,
    ..
  } = inleted();
  let inlet = Arc::new(inlet);
  let log = crate::fixtures::Log::default();
  // The owned permit carries the team's last token of input.
  let reserve = Inlet::reserve_owned(&inlet, Priority::Batch, input);
  let owned = crate::park::park_on(reserve).expect("the lane has room");
  assert_eq!(record.stop.take(), None, "the token still lives");

  let (ticket, _stub) = crate::fixtures::Ticket::new(1, &log);
  assert!(owned.send(crate::fixtures::Item::new(1), ticket).is_ok());
  assert_eq!(queued(&rx), 1);
  // Its send has returned: the token was let go, and the input ended.
  assert_eq!(
    record.stop.take(),
    Some(crate::record::Raised {
      stopping: Stopping::Graceful,
      limit: None,
      grace: None,
    })
  );
}

/// A producer's waker whose wake panics.
struct PanicsAtWake;

impl std::task::Wake for PanicsAtWake {
  fn wake(self: std::sync::Arc<Self>) {
    panic!("a producer's wake that panics");
  }
}

/// Polls `reserve` once with `waker`: it waits, for the lane is full.
fn waits<F: Future>(reserve: core::pin::Pin<&mut F>, waker: &core::task::Waker) {
  let polled = reserve.poll(&mut core::task::Context::from_waker(waker));
  assert!(polled.is_pending(), "the lane is full");
}

#[test]
fn an_unused_owned_permit_gives_its_room_back_under_a_catch() {
  // The receiver is kept: its drop would close the channel, and refuse every reserve.
  let Inleted {
    inlet,
    rx: _rx,
    record,
    input,
    ..
  } = inleted();
  let inlet = Arc::new(inlet);
  // The owned permit holds one unit of the lane's room, and carries the last token of input;
  // seven permits hold the rest.
  let reserve = Inlet::reserve_owned(&inlet, Priority::Batch, input.clone());
  let owned = crate::park::park_on(reserve).expect("the lane has room");
  let held: Vec<_> = (0..7)
    .map(|_| {
      inlet
        .try_reserve(Priority::Batch)
        .expect("the lane has room")
    })
    .collect();
  // A producer waits for room, with a waker that panics when woken.
  let mut waiting = core::pin::pin!(Inlet::reserve_owned(&inlet, Priority::Batch, input));
  waits(
    waiting.as_mut(),
    &core::task::Waker::from(std::sync::Arc::new(PanicsAtWake)),
  );

  // The owned permit is dropped unsent: its room goes to the producer that waits, whose wake
  // panics. The drop does not unwind, and the token goes after it.
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| drop(owned)));
  assert!(unwound.is_ok(), "an unused permit's drop never unwinds");
  assert_eq!(
    record.stop.take(),
    None,
    "the waiting reserve keeps a token"
  );
  drop(held);
}

/// What a `Startles` waker counts: its wakes, and those that ran while the thread was unwinding.
#[derive(Default)]
struct Startled {
  woken: AtomicUsize,
  woken_unwinding: AtomicUsize,
}

/// A producer's waker whose wake panics, but never in a wake that an unwind runs.
struct Startles(std::sync::Arc<Startled>);

impl std::task::Wake for Startles {
  fn wake(self: std::sync::Arc<Self>) {
    self.0.woken.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.woken_unwinding.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("a producer's wake that panics");
    }
  }
}

#[test]
fn a_send_whose_claims_origin_panics_gives_its_permits_room_back_under_a_catch() {
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, _rx) =
    fairlane::channel::<Banded<u32, Unfiled, Priority>, Band<Priority>>(resolved.bands().clone())
      .expect("a resolved team's channel is made");
  let (record, input) = Record::new();
  let observer: std::sync::Arc<dyn Observer> = std::sync::Arc::new(());
  let inlet: Inlet<u32, Unfiled, Priority, fairlane::DefaultPolicy<Band<Priority>>> =
    Inlet::new(tx, record, Arc::new(Quarantine::new(8)), |_| None, observer);
  let inlet = Arc::new(inlet);
  // The send's permit holds one unit of the lane's room; seven permits hold the rest.
  let permit = inlet
    .try_reserve(Priority::Batch)
    .expect("the lane has room");
  let held: Vec<_> = (0..7)
    .map(|_| {
      inlet
        .try_reserve(Priority::Batch)
        .expect("the lane has room")
    })
    .collect();
  // A producer waits for room, with a waker that panics when woken, but not on an unwind.
  let startled = std::sync::Arc::new(Startled::default());
  let mut waiting = core::pin::pin!(Inlet::reserve_owned(&inlet, Priority::Batch, input));
  waits(
    waiting.as_mut(),
    &core::task::Waker::from(std::sync::Arc::new(Startles(std::sync::Arc::clone(
      &startled,
    )))),
  );

  // The send's claim panics in its `origin`: the permit gives its room to the producer that waits,
  // whose wake panics, under a catch, and then the panic goes on to the producer. No wake runs on
  // that panic's unwind.
  let counts = std::sync::Arc::new(LetGo::default());
  let claim = Unfiled(std::sync::Arc::clone(&counts));
  let unwound = catch_unwind(AssertUnwindSafe(|| inlet.send(permit, 1, claim).is_ok()));
  let payload = unwound.expect_err("an origin that panics unwinds its producer's send");
  assert_eq!(message(&*payload).as_str(), "an origin that panics");
  dispose(payload);
  assert_eq!(counts.claims.load(Ordering::SeqCst), 1);
  assert_eq!(counts.dropped_unwinding.load(Ordering::SeqCst), 0);
  assert_eq!(startled.woken.load(Ordering::SeqCst), 1);
  assert_eq!(startled.woken_unwinding.load(Ordering::SeqCst), 0);
  // The room went to the producer that waits.
  let granted = waiting.as_mut().poll(&mut core::task::Context::from_waker(
    core::task::Waker::noop(),
  ));
  assert!(
    matches!(granted, core::task::Poll::Ready(Ok(_))),
    "the room went to the reserve that waits"
  );
  drop(held);
}

#[test]
fn an_unsent_borrowed_permit_gives_its_room_back_under_a_catch() {
  // The abandoned permit comes from `try_reserve` in one arm, and from `reserve` in the other.
  for from_try in [true, false] {
    // The receiver is kept: its drop would close the channel, and refuse every reserve.
    let Inleted {
      inlet,
      rx: _rx,
      input,
      ..
    } = inleted();
    let inlet = Arc::new(inlet);
    // The abandoned permit holds one unit of the lane's room; seven permits hold the rest.
    let abandoned = if from_try {
      inlet
        .try_reserve(Priority::Batch)
        .expect("the lane has room")
    } else {
      crate::park::park_on(inlet.reserve(Priority::Batch)).expect("the lane has room")
    };
    let held: Vec<_> = (0..7)
      .map(|_| {
        inlet
          .try_reserve(Priority::Batch)
          .expect("the lane has room")
      })
      .collect();
    // A producer waits for room, with a waker that panics when woken.
    let mut waiting = core::pin::pin!(Inlet::reserve_owned(&inlet, Priority::Batch, input));
    waits(
      waiting.as_mut(),
      &core::task::Waker::from(std::sync::Arc::new(PanicsAtWake)),
    );

    // The permit is let go unsent: its room goes to the producer that waits, whose wake panics.
    // The drop does not unwind.
    let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(abandoned)));
    assert!(unwound.is_ok(), "an unsent permit's drop never unwinds");
    let granted = waiting.as_mut().poll(&mut core::task::Context::from_waker(
      core::task::Waker::noop(),
    ));
    assert!(
      matches!(granted, core::task::Poll::Ready(Ok(_))),
      "the room went to the reserve that waits"
    );
    drop(held);
  }
}

#[test]
fn a_granted_owned_reserve_that_is_dropped_passes_its_room_on_under_a_catch() {
  // The receiver is kept: its drop would close the channel, and refuse every reserve.
  let Inleted {
    inlet,
    rx: _rx,
    input,
    ..
  } = inleted();
  let inlet = Arc::new(inlet);
  let held: Vec<_> = (0..8)
    .map(|_| {
      inlet
        .try_reserve(Priority::Batch)
        .expect("the lane has room")
    })
    .collect();
  // Two producers wait for room: the first with a waker that counts, the second with one that
  // panics when woken.
  let mut first = core::pin::pin!(Inlet::reserve_owned(&inlet, Priority::Batch, input.clone()));
  let (wakes, waker) = crate::fixtures::Counter::waker();
  waits(first.as_mut(), &waker);
  let mut second = core::pin::pin!(Inlet::reserve_owned(&inlet, Priority::Batch, input));
  waits(
    second.as_mut(),
    &core::task::Waker::from(std::sync::Arc::new(PanicsAtWake)),
  );

  // One unit of room comes back, and is granted to the first.
  let mut held = held;
  drop(held.pop());
  assert_eq!(wakes.wakes(), 1);
  // The first is dropped before it answers: its room passes on to the second, whose wake panics.
  // The drop does not unwind.
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(|| {
    first.set(Inlet::reserve_owned(
      &inlet,
      Priority::Batch,
      crate::record::Record::new().1,
    ));
  }));
  assert!(unwound.is_ok(), "a reserve that is let go never unwinds");
  drop(held);
}

/// A panic's payload that counts its drops.
struct Tracked(std::sync::Arc<AtomicUsize>);

impl Drop for Tracked {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

/// A producer's waker whose wake panics with a payload that counts its drops.
struct PanicsWithTracked(std::sync::Arc<AtomicUsize>);

impl std::task::Wake for PanicsWithTracked {
  fn wake(self: std::sync::Arc<Self>) {
    std::panic::panic_any(Tracked(std::sync::Arc::clone(&self.0)));
  }
}

#[test]
fn a_close_leaves_what_a_waker_panicked_with_to_the_guard() {
  // The receiver is kept: its drop would close the channel, and refuse every reserve.
  let Inleted {
    inlet,
    rx: _rx,
    hears,
    ..
  } = inleted();
  let held: Vec<_> = (0..8)
    .map(|_| {
      inlet
        .try_reserve(Priority::Batch)
        .expect("the lane has room")
    })
    .collect();
  // A producer waits for room, with a waker that panics when woken.
  let drops = std::sync::Arc::new(AtomicUsize::new(0));
  let waker = core::task::Waker::from(std::sync::Arc::new(PanicsWithTracked(
    std::sync::Arc::clone(&drops),
  )));
  let mut waiting = core::pin::pin!(inlet.reserve(Priority::Batch));
  waits(waiting.as_mut(), &waker);

  // The close wakes it: the observer hears the waker's panic, and its payload is the guard's, not
  // dropped on the supervisor's task.
  let mut payloads = Vec::new();
  inlet.close(&mut payloads);
  assert_eq!(hears.panicked(), [CallbackKind::Waker]);
  assert_eq!(payloads.len(), 1);
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  drop(payloads);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  drop(held);
}

/// An observer whose drop panics.
struct ShatteringObserver;

impl Observer for ShatteringObserver {}

impl Drop for ShatteringObserver {
  fn drop(&mut self) {
    if !std::thread::panicking() {
      panic!("an observer whose drop panics");
    }
  }
}

/// An inlet whose observer's drop panics, the team's first token of input, and the channel's
/// receiver: the inlet holds the observer's one reference.
fn shattering_inlet() -> (Arc<Tested>, crate::record::Counted, crate::fixtures::Rx) {
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, rx) = crate::fixtures::channel(&resolved);
  let (record, input) = Record::new();
  let observer: std::sync::Arc<dyn Observer> = std::sync::Arc::new(ShatteringObserver);
  let inlet = Inlet::new(
    tx,
    record,
    Arc::new(Quarantine::new(8)),
    crate::fixtures::fingerprint,
    observer,
  );
  (Arc::new(inlet), input, rx)
}

#[test]
fn an_owned_permit_that_outlives_its_team_lets_the_inlet_go_under_a_catch() {
  let (inlet, input, _rx) = shattering_inlet();
  let owned = crate::park::park_on(Inlet::reserve_owned(&inlet, Priority::Batch, input))
    .expect("the lane has room");
  // The team goes: the owned permit holds the last of the inlet, and of its observer.
  drop(inlet);
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(owned)));
  assert!(
    unwound.is_ok(),
    "the inlet's observer is let go under a catch"
  );
}

#[test]
fn an_unpolled_owned_reserve_that_outlives_its_team_lets_the_inlet_go_under_a_catch() {
  let (inlet, input, _rx) = shattering_inlet();
  let reserve = Inlet::reserve_owned(&inlet, Priority::Batch, input);
  drop(inlet);
  let unwound = std::panic::catch_unwind(core::panic::AssertUnwindSafe(move || drop(reserve)));
  assert!(
    unwound.is_ok(),
    "the inlet's observer is let go under a catch"
  );
}

/// An observer whose every `observe` panics, with a payload that counts its drops.
struct PanicsObserving {
  calls: AtomicUsize,
  drops: std::sync::Arc<AtomicUsize>,
}

impl Observer for PanicsObserving {
  fn observe(&self, _: &Event) {
    self.calls.fetch_add(1, Ordering::SeqCst);
    std::panic::panic_any(Tracked(std::sync::Arc::clone(&self.drops)));
  }
}

#[test]
fn a_close_keeps_the_observers_own_panics_for_the_guard() {
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, _rx) = crate::fixtures::channel(&resolved);
  let (record, _input) = Record::new();
  let drops = std::sync::Arc::new(AtomicUsize::new(0));
  let observer = std::sync::Arc::new(PanicsObserving {
    calls: AtomicUsize::new(0),
    drops: std::sync::Arc::clone(&drops),
  });
  let inlet = Inlet::new(
    tx,
    record,
    Arc::new(Quarantine::new(8)),
    crate::fixtures::fingerprint,
    observer.clone(),
  );
  let held: Vec<_> = (0..8)
    .map(|_| {
      inlet
        .try_reserve(Priority::Batch)
        .expect("the lane has room")
    })
    .collect();
  // A producer waits for room, with a waker that panics when woken.
  let waker = core::task::Waker::from(std::sync::Arc::new(PanicsWithTracked(
    std::sync::Arc::clone(&drops),
  )));
  let mut waiting = core::pin::pin!(inlet.reserve(Priority::Batch));
  waits(waiting.as_mut(), &waker);

  // The close wakes it, and the observer that hears of that panic panics too, and again as it hears
  // of its own: each payload is the guard's, and none is dropped on the supervisor's task.
  let mut payloads = Vec::new();
  inlet.close(&mut payloads);
  assert_eq!(observer.calls.load(Ordering::SeqCst), 2);
  assert_eq!(payloads.len(), 3);
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  drop(payloads);
  assert_eq!(drops.load(Ordering::SeqCst), 3);
  drop(held);
}

/// What a `Watched` waker counts: its drops, and those that ran while the thread was unwinding.
#[cfg(not(loom))]
#[derive(Default)]
struct Watch {
  dropped: AtomicUsize,
  dropped_unwinding: AtomicUsize,
}

/// A producer's waker whose last drop is counted.
#[cfg(not(loom))]
struct Watched(std::sync::Arc<Watch>);

#[cfg(not(loom))]
#[allow(
  clippy::manual_noop_waker,
  reason = "the waker is made for its drop, and is never woken"
)]
impl std::task::Wake for Watched {
  fn wake(self: std::sync::Arc<Self>) {}
}

#[cfg(not(loom))]
impl Drop for Watched {
  fn drop(&mut self) {
    self.0.dropped.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    }
  }
}

/// A reserve on a full lane, as the channel's is: its first poll keeps a clone of its waker, and a
/// later poll with another waker clones that one through the crate's clone, keeping the first
/// until the clone is made.
#[cfg(not(loom))]
struct Reregisters {
  kept: Option<core::task::Waker>,
}

#[cfg(not(loom))]
impl Future for Reregisters {
  type Output = ();

  fn poll(
    mut self: core::pin::Pin<&mut Self>,
    cx: &mut core::task::Context<'_>,
  ) -> core::task::Poll<()> {
    let fresh = match &self.kept {
      Some(kept) if kept.will_wake(cx.waker()) => return core::task::Poll::Pending,
      Some(_) => crate::cell::clone_waker(cx.waker()),
      None => cx.waker().clone(),
    };
    self.kept = Some(fresh);
    core::task::Poll::Pending
  }
}

#[cfg(not(loom))]
#[test]
fn a_reserve_whose_new_wakers_clone_panics_lets_its_first_waker_go_before_the_panic_goes_on() {
  let watch = std::sync::Arc::new(Watch::default());
  let first = core::task::Waker::from(std::sync::Arc::new(Watched(std::sync::Arc::clone(&watch))));
  let mut reserve = Box::pin(reserved(Reregisters { kept: None }));
  assert!(
    reserve
      .as_mut()
      .poll(&mut core::task::Context::from_waker(&first))
      .is_pending()
  );
  // The reserve keeps the one clone of the first waker that is left.
  drop(first);
  let (_, second) = crate::fixtures::Counter::waker();
  crate::cell::tests::panic_at_the_next_clone();
  // The reserve goes with the poll, which answers the clone's panic for its caller to send on: a
  // reserve whose poll unwound would let the first waker go on that unwind.
  let unwound = catch_unwind(AssertUnwindSafe(move || {
    let mut reserve = reserve;
    let polled = reserve
      .as_mut()
      .poll(&mut core::task::Context::from_waker(&second));
    match polled {
      core::task::Poll::Ready(Err(payload)) => payload,
      core::task::Poll::Ready(Ok(())) | core::task::Poll::Pending => {
        panic!("the poll answers the clone's panic")
      }
    }
  }));
  let payload = unwound.expect("the poll answers the clone's panic, once the reserve is let go");
  assert_eq!(message(&*payload).as_str(), "a waker's clone that panics");
  dispose(payload);
  // The first waker went with its reserve before the panic went on, with no unwind in progress.
  assert_eq!(watch.dropped.load(Ordering::SeqCst), 1);
  assert_eq!(watch.dropped_unwinding.load(Ordering::SeqCst), 0);
}

/// An observer whose drop is counted, and whose drops that ran while the thread was unwinding are
/// counted apart.
#[cfg(not(loom))]
struct WatchedObserver(std::sync::Arc<Watch>);

#[cfg(not(loom))]
impl Observer for WatchedObserver {}

#[cfg(not(loom))]
impl Drop for WatchedObserver {
  fn drop(&mut self) {
    self.0.dropped.fetch_add(1, Ordering::SeqCst);
    if std::thread::panicking() {
      self.0.dropped_unwinding.fetch_add(1, Ordering::SeqCst);
    }
  }
}

/// A producer's waker whose last drop panics, but never in a drop that an unwind runs.
#[cfg(not(loom))]
struct ShattersAtItsDrop;

#[cfg(not(loom))]
#[allow(
  clippy::manual_noop_waker,
  reason = "the waker is made for its drop, and is never woken"
)]
impl std::task::Wake for ShattersAtItsDrop {
  fn wake(self: std::sync::Arc<Self>) {}
}

#[cfg(not(loom))]
impl Drop for ShattersAtItsDrop {
  fn drop(&mut self) {
    if !std::thread::panicking() {
      panic!("a waker whose drop panics");
    }
  }
}

#[cfg(not(loom))]
#[test]
fn an_owned_send_whose_origin_panics_lets_its_inlet_go_before_the_panic_goes_on() {
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, _rx) =
    fairlane::channel::<Banded<u32, Unfiled, Priority>, Band<Priority>>(resolved.bands().clone())
      .expect("a resolved team's channel is made");
  let (record, input) = Record::new();
  let watch = std::sync::Arc::new(Watch::default());
  let observer: std::sync::Arc<dyn Observer> =
    std::sync::Arc::new(WatchedObserver(std::sync::Arc::clone(&watch)));
  let inlet = Arc::new(Inlet::new(
    tx,
    record,
    Arc::new(Quarantine::new(8)),
    |_| None,
    observer,
  ));
  let owned = crate::park::park_on(Inlet::reserve_owned(&inlet, Priority::Batch, input))
    .expect("the lane has room");
  // The team goes: the owned permit holds the last of the inlet, and of its observer.
  drop(inlet);

  // The send's claim panics in its `origin`: the permit gives its room back, the token and the
  // inlet go, the observer with it, and only then does the panic go on.
  let counts = std::sync::Arc::new(LetGo::default());
  let claim = Unfiled(std::sync::Arc::clone(&counts));
  let unwound = catch_unwind(AssertUnwindSafe(move || owned.send(1, claim).is_ok()));
  let payload = unwound.expect_err("an origin that panics unwinds the owned send");
  assert_eq!(message(&*payload).as_str(), "an origin that panics");
  dispose(payload);
  assert_eq!(watch.dropped.load(Ordering::SeqCst), 1);
  assert_eq!(
    watch.dropped_unwinding.load(Ordering::SeqCst),
    0,
    "the observer went on the origin's unwind"
  );
  assert_eq!(counts.dropped_unwinding.load(Ordering::SeqCst), 0);
}

#[cfg(not(loom))]
#[test]
fn an_owned_reserve_whose_poll_panics_lets_its_inlet_go_before_the_panic_goes_on() {
  let resolved = crate::fixtures::resolved(1, 4);
  let (tx, _rx) = crate::fixtures::channel(&resolved);
  // A sender of the test's own holds every unit of the lane's room, apart from the inlet.
  let holder = tx.clone();
  let mut held = Vec::new();
  while let Ok(permit) = holder.try_reserve(Band::Work(Priority::Batch)) {
    held.push(permit);
  }
  assert!(!held.is_empty(), "the lane had room to hold");
  let (record, input) = Record::new();
  let watch = std::sync::Arc::new(Watch::default());
  let observer: std::sync::Arc<dyn Observer> =
    std::sync::Arc::new(WatchedObserver(std::sync::Arc::clone(&watch)));
  let inlet: Arc<Tested> = Arc::new(Inlet::new(
    tx,
    record,
    Arc::new(Quarantine::new(8)),
    crate::fixtures::fingerprint,
    observer,
  ));
  // The owned reserve waits for room, in line with a waker whose last drop panics; the line keeps
  // the one clone of it that is left. Then the team goes: the reserve holds the last of the inlet.
  let mut reserve = Box::pin(Inlet::reserve_owned(&inlet, Priority::Batch, input));
  {
    let first = core::task::Waker::from(std::sync::Arc::new(ShattersAtItsDrop));
    waits(reserve.as_mut(), &first);
  }
  drop(inlet);

  // A poll with another waker replaces the first, whose drop panics inside the channel's poll. The
  // reserve is dropped inside that unwind, as a runtime drops a task whose poll panicked: by then
  // it holds neither the token nor the inlet.
  let (_, second) = crate::fixtures::Counter::waker();
  let unwound = catch_unwind(AssertUnwindSafe(move || {
    let mut reserve = reserve;
    let _ = reserve
      .as_mut()
      .poll(&mut core::task::Context::from_waker(&second));
  }));
  let payload = unwound.expect_err("the waker's panic goes on through the owned reserve");
  assert_eq!(message(&*payload).as_str(), "a waker whose drop panics");
  dispose(payload);
  assert_eq!(watch.dropped.load(Ordering::SeqCst), 1);
  assert_eq!(
    watch.dropped_unwinding.load(Ordering::SeqCst),
    0,
    "the observer went on the reserve's unwind"
  );
  drop(held);
}

#[test]
fn an_envelope_let_go_settles_its_claim_before_its_payload_goes() {
  let settling = crate::fixtures::Settling::default();
  drop(Envelope::new(settling.watch("payload"), settling.claim()));
  // The guard's own origin goes with the claim, and the member's copy last.
  assert_eq!(
    settling.drops(),
    [("origin", 1), ("payload", 1), ("origin", 1)]
  );
}

#[cfg(not(loom))]
mod lock_counts {
  use core::{convert::Infallible, num::NonZeroUsize, time::Duration};
  use std::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicUsize, Ordering},
  };

  use agnostic_lite::tokio::TokioRuntime;
  use fairlane::LaneOptions;

  use crate::{
    Build, Claim, Deadline, Fault, Limit, Machine, Member, Outcome, Parts, Priority, Shutdown,
    TeamOptions, Turn, Unbuilt, Width, Work, pooled, sync::locks_taken,
  };

  fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero count")
  }

  fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
      .worker_threads(2)
      .enable_time()
      .build()
      .expect("tokio runtime")
  }

  struct Gate {
    state: Mutex<(bool, bool)>,
    changed: Condvar,
    settled: AtomicUsize,
    marks: Mutex<Vec<(u64, u64, usize)>>,
  }

  impl Gate {
    fn new() -> Arc<Self> {
      Arc::new(Self {
        state: Mutex::new((false, false)),
        changed: Condvar::new(),
        settled: AtomicUsize::new(0),
        marks: Mutex::new(Vec::new()),
      })
    }

    fn enter_and_wait(&self) {
      let mut state = self.state.lock().unwrap();
      state.0 = true;
      self.changed.notify_all();
      while !state.1 {
        state = self.changed.wait(state).unwrap();
      }
    }

    fn wait_entered(&self) {
      let mut state = self.state.lock().unwrap();
      while !state.0 {
        state = self.changed.wait(state).unwrap();
      }
    }

    fn open(&self) {
      let mut state = self.state.lock().unwrap();
      state.1 = true;
      self.changed.notify_all();
    }

    fn wait_settled(&self, want: usize) {
      while self.settled.load(Ordering::SeqCst) < want {
        std::thread::sleep(Duration::from_millis(1));
      }
    }
  }

  struct Ticket(Arc<Gate>);

  impl Claim for Ticket {
    type Answer = ();
    type Fault = &'static str;
    type Origin = u64;

    fn origin(&self) -> u64 {
      7
    }

    fn is_withdrawn(&self) -> bool {
      false
    }

    fn settle(self, _outcome: Outcome<(), &'static str>) {
      self.0.settled.fetch_add(1, Ordering::SeqCst);
    }
  }

  struct Body {
    gate: Arc<Gate>,
    marks: Vec<(u64, u64, usize)>,
  }

  impl Drop for Body {
    fn drop(&mut self) {
      self.gate.marks.lock().unwrap().append(&mut self.marks);
    }
  }

  impl Work for Body {
    type Item = u64;
    type Output = Infallible;
    type Answer = ();
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<&'static str>> {
      let begins = locks_taken();
      if self.marks.is_empty() {
        self.gate.enter_and_wait();
      }
      let items = turn.items().len();
      for at in 0..items {
        let _ = turn.answer(at, ());
      }
      self.marks.push((begins, locks_taken(), items));
      Ok(())
    }
  }

  struct Factory(Arc<Gate>);

  impl Build for Factory {
    type State = Body;
    type Error = &'static str;

    fn build(&self, _member: Member) -> Result<Body, Unbuilt<&'static str>> {
      Ok(Body {
        gate: Arc::clone(&self.0),
        marks: Vec::with_capacity(512),
      })
    }
  }

  #[test]
  #[cfg_attr(miri, ignore)]
  fn pooled_send_takes_no_locks_and_turn_matches_seven_plus_twelve_per_item() {
    for batch in [1usize, 8, 32] {
      let gate = Gate::new();
      runtime().block_on(async {
        let team = TeamOptions::new(
          "cost",
          Width::Fixed(nz(1)),
          Limit::Unlimited,
          Limit::Unlimited,
        )
        .with_sample_period(Duration::from_millis(50));
        let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(256)));
        let options = pooled::Options::new(team, lanes)
          .with_batch(Priority::Batch, nz(batch))
          .with_batch_ceiling(Priority::Batch, nz(batch))
          .resolve(&Machine::with_cores(NonZeroUsize::MIN))
          .expect("options resolve");
        let parts = Parts::new(Factory(Arc::clone(&gate)), (), ());
        let (team, producer) =
          pooled::threads::<_, _, Ticket, _, _, _>(TokioRuntime, options, parts)
            .await
            .expect("pooled team")
            .into_parts();

        let total = 1 + 4 * batch;
        for item in 0..total as u64 {
          let before = locks_taken();
          let permit = producer.reserve(Priority::Batch).await.expect("room");
          permit
            .send(item, Ticket(Arc::clone(&gate)))
            .map_err(|_| ())
            .expect("sent");
          if item == 0 {
            gate.wait_entered();
          } else {
            assert_eq!(
              locks_taken() - before,
              0,
              "pooled send to busy team takes no locks"
            );
          }
        }

        gate.open();
        gate.wait_settled(total);
        drop(producer);
        let _ = team
          .shutdown(Shutdown::Graceful(Deadline::unlimited()))
          .await;
      });

      let marks = gate.marks.lock().unwrap();
      let full: Vec<(u64, u64)> = marks
        .windows(2)
        .skip(1)
        .filter(|pair| pair[0].2 == batch && pair[1].2 == batch)
        .map(|pair| (pair[1].0 - pair[0].0, pair[0].1 - pair[0].0))
        .collect();
      assert!(
        !full.is_empty(),
        "batch={batch}: expected steady-state full-batch turns, got {marks:?}"
      );
      let expected_whole = 7 + 12 * batch as u64;
      let expected_inside = 8 * batch as u64;
      for (whole, inside) in full {
        assert_eq!(whole, expected_whole, "batch={batch}: whole turn locks");
        assert_eq!(inside, expected_inside, "batch={batch}: inside work locks");
      }
    }
  }
}
