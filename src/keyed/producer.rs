//! Erased producer ports, permits, and public [`Producer`] for a keyed team.

use core::{
  any::Any,
  convert::Infallible,
  fmt,
  future::Future,
  hash::Hash,
  marker::PhantomData,
  num::{NonZeroU32, NonZeroUsize},
  panic::AssertUnwindSafe,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  panic::{catch_unwind, resume_unwind},
  sync::Arc as StdArc,
};

use fairlane::{DefaultPolicy, OwnedPermit as ChannelOwnedPermit, ReserveOwned, SendError, Single};
use hybrid_array::ArraySize;
use typenum::Unsigned as _;

use crate::{
  CallbackKind, CallbackPanic, Claim, Displacement, Event, Fingerprint, Limit, Loss, MemberIndex,
  Observer, OwnedPermit, Refused, Returned, Stopping, TeamLane, TryRefused, Unanswered,
  between::{Between, Lifts, Straight},
  claim::{discard, dispose, let_go},
  driver::{Counted, Record},
  entry::{Entry, Queue, Wakes},
  event::tell,
  held::Held,
  keyed::{Address, Members, Placer, address::HeldAddress, partitioner::Roster},
  lists::Row,
  member::Caught,
  policy::TeamPolicy,
  pooled::{Envelope, reserved},
  quarantine::Quarantine,
  streams::{Covered, Scopes},
  sync::Arc,
  table::StreamTable,
  team::{ChannelReadings, ChannelSnapshot, LaneReading, StreamReadings},
};

/// The open stream a keyed reserve or permit has joined, with its state and lane count erased.
pub(crate) trait OpenStream: Send + Sync {
  /// The stream's id, for simulator bookkeeping.
  #[cfg(test)]
  fn id(&self) -> crate::streams::StreamId;

  /// Notes that an item was committed to this stream's queue and returns any owed member wakes.
  fn committed(self: StdArc<Self>) -> Wakes;

  /// Notes that a reserve or permit went unsent; where the table must hear of it, tells the table.
  fn unsent(&self, ending: bool, caught: &mut Vec<Caught>);

  /// Whether the table closed this stream: one load, and no lock.
  fn is_closed(&self) -> bool;

  /// The outcome that closed this stream, where it is closed.
  fn refusal(&self) -> Option<Unanswered<Infallible>>;

  /// Interrupts this stream because a send was refused by the team's quarantine.
  fn blamed(&self, loss: Loss, caught: &mut Vec<Caught>);
}

impl<I, G, S, N, B> OpenStream for Entry<Queue<I, G>, G::Origin, S, N, B>
where
  I: Send + 'static,
  G: Claim,
  S: Send + 'static,
  N: ArraySize,
  B: crate::between::Between + 'static,
{
  #[cfg(test)]
  fn id(&self) -> crate::streams::StreamId {
    Entry::id(self)
  }

  fn committed(self: StdArc<Self>) -> Wakes {
    Entry::committed(&self)
  }

  fn unsent(&self, ending: bool, caught: &mut Vec<Caught>) {
    if Entry::unsent(self, ending)
      && let Some(team) = self.team()
    {
      team.dropped(self.id(), ending, caught);
    }
  }

  fn is_closed(&self) -> bool {
    Entry::is_closed(self)
  }

  fn refusal(&self) -> Option<Unanswered<Infallible>> {
    Entry::refusal(self)
  }

  fn blamed(&self, loss: Loss, caught: &mut Vec<Caught>) {
    if let Some(team) = self.team() {
      team.refused(self.id(), Displacement::Quarantined(loss), caught);
    }
  }
}

/// Live stream-cap setter erased over a keyed team's key, scope, item, claim, state, and lane
/// count.
pub(crate) trait MaxStreams: Send + Sync {
  /// Replaces the live stream cap for future openings (`None` removes the cap).
  fn set_max_streams(&self, most: Option<NonZeroUsize>);
}

/// The stream table behind a keyed [`Producer`], erased over the stream's state, mobility, and
/// lane count.
pub(crate) trait Directory<K, C, I, G: Claim>: Roster + MaxStreams + Send + Sync {
  /// Finds or opens the stream for `address` in `lane`, returning a waiting queue reserve or the
  /// table's refusal.
  fn join(
    &self,
    address: &Address<K, C>,
    lane: usize,
    placed: Option<MemberIndex>,
    caught: &mut Vec<Caught>,
  ) -> Result<Joining<I, G>, Unanswered<Infallible>>;

  /// Gives up the newest stream of `address`'s key under its scope; returns whether one was found.
  fn give_up(&self, address: &Address<K, C>, caught: &mut Vec<Caught>) -> bool;

  /// Snapshots every scope the table remembers, in order.
  fn scopes(&self) -> Scopes<StdArc<C>>;

  /// Ends every stream under a scope in `covered` and forgets those scopes; returns how many
  /// streams ended.
  fn release(&self, covered: &Covered<'_, StdArc<C>>, caught: &mut Vec<Caught>) -> usize;

  /// Leaves `scopes`, a snapshot that is done with, to the team, which lets each go.
  fn let_go(&self, scopes: Scopes<StdArc<C>>, caught: &mut Vec<Caught>);

  /// Current stream-table counts under one short hold.
  fn readings(&self) -> StreamReadings;
}

/// What every send of a keyed team reads on the sender's thread.
pub(crate) struct Checks<I> {
  pub(crate) record: Arc<Record>,
  pub(crate) quarantine: Arc<Quarantine>,
  pub(crate) fingerprint: fn(&I) -> Option<Fingerprint>,
  pub(crate) observer: Held<StdArc<dyn Observer>>,
}

impl<I> Checks<I> {
  /// Builds the shared producer checks for a keyed team.
  pub(crate) fn new(
    record: Arc<Record>,
    quarantine: Arc<Quarantine>,
    fingerprint: fn(&I) -> Option<Fingerprint>,
    observer: StdArc<dyn Observer>,
  ) -> Self {
    Self {
      record,
      quarantine,
      fingerprint,
      observer: Held::new(observer),
    }
  }

  /// The team's observer, kept until `Checks` drops.
  fn observer(&self) -> &dyn Observer {
    &**self
      .observer
      .get()
      .expect("producer checks keep their observer until they go")
  }

  /// The team's recorded refusal, as a producer reads it.
  pub(crate) fn refused(&self) -> Refused {
    let refusal = self.record.refusal();
    debug_assert!(
      refusal.is_some(),
      "a team refuses a producer only once its refusal is recorded"
    );
    refusal.map_or(Refused::Stopped(Stopping::Aborting), Refused::of)
  }

  /// Reports every caught callback panic to the team's observer on the caller's thread.
  pub(crate) fn tell_caught(&self, caught: Vec<Caught>) {
    let observer = self.observer();
    for item in caught {
      let call = item.call;
      let panicked = CallbackPanic::caught(call, item.into_payload());
      tell(observer, &Event::CallbackPanicked(panicked));
    }
  }

  /// Returns the blaming loss if `item`'s fingerprint is currently quarantined.
  fn quarantined(&self, item: &I) -> Option<Loss> {
    if self.quarantine.is_empty() {
      return None;
    }
    match catch_unwind(AssertUnwindSafe(|| (self.fingerprint)(item))) {
      Ok(fingerprint) => fingerprint.and_then(|fingerprint| self.quarantine.blamed(&fingerprint)),
      Err(payload) => {
        let panicked = CallbackPanic::caught(CallbackKind::Fingerprint, payload);
        tell(self.observer(), &Event::CallbackPanicked(panicked));
        None
      }
    }
  }

  /// Opens a refused envelope, lets go of its copied origins under catch, and hands back `item`
  /// and `claim` with `refused`.
  fn returned<G: Claim>(&self, envelope: Envelope<I, G>, refused: Refused) -> Returned<I, G> {
    let (item, guard, origin) = envelope.open();
    let mut caught = Vec::new();
    let claim = guard.into_claim(&mut caught);
    let_go(origin, CallbackKind::Drop, &mut caught);
    self.tell_caught(caught);
    Returned::new(item, claim, refused)
  }
}

/// A reserve waiting for room in a keyed stream's queue.
///
/// Dropped unsent, releases the channel reserve first while the stream handle keeps the queue
/// alive, then notifies `unsent(ends)` without unwinding.
pub(crate) struct Joining<I, G: Claim> {
  pub(crate) reserve: Held<ReserveOwned<Envelope<I, G>, Single, DefaultPolicy<Single>>>,
  pub(crate) stream: Option<StdArc<dyn OpenStream>>,
  pub(crate) ends: bool,
}

impl<I, G: Claim> Drop for Joining<I, G> {
  fn drop(&mut self) {
    if let Some(reserve) = self.reserve.take() {
      discard(reserve);
    }
    if let Some(stream) = self.stream.take() {
      let mut caught = Vec::new();
      stream.unsent(self.ends, &mut caught);
      for item in caught {
        dispose(item.into_payload());
      }
      discard(stream);
    }
  }
}

/// Owned capacity reserved in a keyed stream's queue for one send.
///
/// Dropped unsent, drops the channel permit first while the stream handle keeps the queue alive,
/// notifies `unsent(ends)`, then drops the input token and remaining handles without unwinding.
pub(crate) struct Joined<I, G: Claim> {
  permit: Held<ChannelOwnedPermit<Envelope<I, G>, Single, DefaultPolicy<Single>>>,
  stream: Option<StdArc<dyn OpenStream>>,
  ends: bool,
  checks: StdArc<Checks<I>>,
  token: Option<Counted>,
}

impl<I, G: Claim> Joined<I, G> {
  /// Wraps a granted stream permit alongside its stream handle, ending flag, checks, and input
  /// token.
  pub(crate) fn new(
    permit: ChannelOwnedPermit<Envelope<I, G>, Single, DefaultPolicy<Single>>,
    stream: StdArc<dyn OpenStream>,
    ends: bool,
    checks: StdArc<Checks<I>>,
    token: Counted,
  ) -> Self {
    Self {
      permit: Held::new(permit),
      stream: Some(stream),
      ends,
      checks,
      token: Some(token),
    }
  }

  /// The stream id this permit joined, for simulator bookkeeping.
  #[cfg(test)]
  pub(crate) fn stream_id(&self) -> Option<crate::streams::StreamId> {
    self.stream.as_ref().map(|stream| stream.id())
  }

  /// Commits `item` and `claim` into the stream's queue, or hands them back with the refusal.
  #[expect(
    clippy::result_large_err,
    reason = "a send handed back is the cold path, and its type is the public one"
  )]
  pub(crate) fn send(mut self, item: I, claim: G) -> Result<(), Returned<I, G>> {
    let permit = self
      .permit
      .take()
      .expect("a joined permit holds its channel permit until send");
    let stream = self
      .stream
      .take()
      .expect("a joined permit holds its stream until send");
    let ends = self.ends;
    let token = self.token.take();
    let checks = StdArc::clone(&self.checks);
    // Drop `self` now with empty slots so nothing runs on an early return or unwind.
    drop(self);

    let mut caught = Vec::new();
    let refused = match checks.quarantined(&item) {
      Some(loss) => {
        stream.blamed(loss.clone(), &mut caught);
        Some(Refused::Quarantined(loss))
      }
      // The table closes a stream before anyone closes the stream's queue, and other callers are
      // refused from then on. The queue would still take this item, behind their refusals.
      None if stream.is_closed() => Some(
        stream
          .refusal()
          .map_or_else(|| checks.refused(), Refused::of),
      ),
      None => None,
    };
    if let Some(refused) = refused {
      discard(permit);
      stream.unsent(ends, &mut caught);
      checks.tell_caught(caught);
      drop(token);
      discard(stream);
      return Err(Returned::new(item, claim, refused));
    }

    let envelope = match catch_unwind(AssertUnwindSafe(|| {
      let envelope = Envelope::new(item, claim);
      if ends { envelope.ending() } else { envelope }
    })) {
      Ok(envelope) => envelope,
      Err(panic) => {
        discard(permit);
        let mut caught = Vec::new();
        stream.unsent(ends, &mut caught);
        checks.tell_caught(caught);
        drop(token);
        discard(stream);
        drop(checks);
        resume_unwind(panic);
      }
    };

    let sent = catch_unwind(AssertUnwindSafe(move || permit.send(envelope)));
    match sent {
      Ok(Ok(())) => {
        let wakes = StdArc::clone(&stream).committed();
        let mut caught = Vec::new();
        wakes.wake(&mut caught);
        checks.tell_caught(caught);
        drop(token);
        discard(stream);
        Ok(())
      }
      Err(payload) => {
        dispose(payload);
        let wakes = StdArc::clone(&stream).committed();
        let mut caught = Vec::new();
        wakes.wake(&mut caught);
        checks.tell_caught(caught);
        drop(token);
        discard(stream);
        Ok(())
      }
      Ok(Err(SendError(envelope))) => {
        let refused = stream
          .refusal()
          .map_or_else(|| checks.refused(), Refused::of);
        let mut caught = Vec::new();
        stream.unsent(ends, &mut caught);
        checks.tell_caught(caught);
        let returned = checks.returned(envelope, refused);
        drop(token);
        discard(stream);
        Err(returned)
      }
    }
  }
}

impl<I, G: Claim> Drop for Joined<I, G> {
  fn drop(&mut self) {
    if let Some(permit) = self.permit.take() {
      discard(permit);
    }
    if let Some(stream) = self.stream.take() {
      let mut caught = Vec::new();
      stream.unsent(self.ends, &mut caught);
      for item in caught {
        dispose(item.into_payload());
      }
      drop(self.token.take());
      discard(stream);
    } else {
      drop(self.token.take());
    }
  }
}

/// The way items enter a keyed team.
///
/// Cloning shares the same stream table and keeps the team's input open until the last producer
/// and the last owned permit have been dropped.
///
/// Every caller of a keyed producer is bound by the team contract documented on
/// [`pooled::Producer`](crate::pooled::Producer) and the crate's [caller code](crate#caller-code)
/// contract.
///
/// # Lanes
///
/// The lane belongs to the stream, and the item that opens the stream decides it. An item that
/// comes while its stream is open joins it there, whatever lane its own reserve names. So the
/// opening item's lane is the one whose [`depth`](crate::keyed::Options::depth) bounds the stream's
/// queue, in which the stream waits for a member, under which a snapshot counts it, and which
/// [`Parent::lane_index`](crate::Parent::lane_index) names below. Give items that belong to two
/// lanes two keys.
///
/// # Scopes, releases, and bounds
///
/// Each item names a key and an optional scope through [`Address`], whose scope order governs
/// which stream takes the item and when an earlier stream is superseded. A caller releases every
/// scope it has used — including scopes that were superseded by later ones — so the table can
/// forget them. Once a scope is released, it is over: any item still queued under it reads
/// [`Displacement::Released`], and any later item under it is refused as released, whatever its
/// key. An item of a scope earlier than its key's latest is refused as superseded, released or not.
///
/// The team remembers for this as many released scopes as
/// [`with_released_scopes`](crate::keyed::Options::with_released_scopes) says, the newest of them.
/// A scope that was released before those is forgotten, and an item that comes under it opens a
/// stream again.
///
/// `max_streams` bounds how many streams hold an open queue at once. Items, keys, scopes, and
/// stream states taken out by a give-up, a release, or a later scope wait for the team's flusher
/// beside that cap, with no bound of their own.
///
/// A key's `Eq` and a scope's `Ord` run under the stream table's lock and must be pure. A
/// comparison that is not pure can leave the table in an inconsistent state, such as a stream
/// taking another key's items or a stream that is never closed.
pub struct Producer<K, C, I, G: Claim, L: TeamLane, U> {
  checks: StdArc<Checks<I>>,
  dir: StdArc<dyn Directory<K, C, I, G>>,
  limits: StdArc<dyn MaxStreams>,
  /// Held: whichever producer, or pending reserve, goes last lets it go.
  placer: StdArc<Held<U>>,
  policy: TeamPolicy<Row<L::N>>,
  token: Counted,
}

impl<K, C, I, G: Claim, L: TeamLane, U> Producer<K, C, I, G, L, U> {
  /// Builds a keyed producer over `table`, `checks`, `placer`, `policy`, and the team's input
  /// `token`.
  pub(crate) fn new<S, B>(
    checks: StdArc<Checks<I>>,
    table: StdArc<StreamTable<K, C, I, G, S, L::N, B>>,
    placer: U,
    policy: TeamPolicy<Row<L::N>>,
    token: Counted,
  ) -> Self
  where
    K: Eq + Hash + Send + Sync + 'static,
    C: Ord + Send + Sync + 'static,
    I: Send + 'static,
    S: Send + 'static,
    B: Lifts<I, G> + 'static,
  {
    let dir_table = StdArc::clone(&table);
    let dir: StdArc<dyn Directory<K, C, I, G>> = dir_table;
    let limits: StdArc<dyn MaxStreams> = table;
    Self {
      checks,
      dir,
      limits,
      placer: StdArc::new(Held::new(placer)),
      policy,
      token,
    }
  }
}

impl<K, C, I, G, L, U> Producer<K, C, I, G, L, U>
where
  K: Eq + Hash + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim,
  L: TeamLane,
  U: Placer<K>,
{
  /// Reserves one unit of capacity for `address`, waiting until room is available in that stream's
  /// queue or the team refuses. `lane` is the stream's lane where this item opens the stream; an
  /// open stream keeps the lane that it was opened in, as [`Producer`](Self) says.
  ///
  /// The refusing flag, placer, key hash, and table lookup run on the first poll of the returned
  /// future; nothing is cloned before that poll. A panic of the placer, of a key's `Hash` or `Eq`,
  /// or of a scope's `Ord` unwinds out of that poll, leaving the table as it was.
  ///
  /// # Errors
  ///
  /// [`Refused`], where the team is stopping or has died, or the stream's opening or address was
  /// refused by the table.
  #[expect(
    clippy::result_large_err,
    reason = "the refusal is the cold path, and its type is the public refusal"
  )]
  pub async fn reserve(
    &self,
    address: &Address<K, C>,
    lane: L,
  ) -> Result<OwnedPermit<I, G, L>, Refused> {
    match reserve_with(
      &self.checks,
      &self.dir,
      &self.placer,
      &self.token,
      address,
      lane,
    )
    .await
    {
      ReserveOutcome::Ready(result) => result,
      ReserveOutcome::Panicked(panic) => resume_unwind(panic),
    }
  }

  /// Reserves an owned unit of capacity for `address`, by a future that does not borrow `self` or
  /// `address`. `lane` is the stream's lane where this item opens the stream, as
  /// [`reserve`](Self::reserve) says.
  ///
  /// Keeps the team's input open while the reserve is pending and until the returned
  /// [`OwnedPermit`] is sent or dropped.
  ///
  /// # Errors
  ///
  /// [`Refused`], where the team is stopping or has died, or the stream's opening or address was
  /// refused by the table.
  #[expect(
    clippy::result_large_err,
    reason = "the refusal is the cold path, and its type is the public refusal"
  )]
  pub fn reserve_owned(
    &self,
    address: &Address<K, C>,
    lane: L,
  ) -> impl Future<Output = Result<OwnedPermit<I, G, L>, Refused>> + use<K, C, I, G, L, U> {
    let checks = StdArc::clone(&self.checks);
    let dir = StdArc::clone(&self.dir);
    let placer = StdArc::clone(&self.placer);
    let token = self.token.clone();
    let address = HeldAddress::of(address);
    async move {
      match reserve_with(&checks, &dir, &placer, &token, address.get(), lane).await {
        ReserveOutcome::Ready(result) => result,
        ReserveOutcome::Panicked(panic) => {
          drop(token);
          drop(placer);
          discard(dir);
          discard(checks);
          drop(address);
          resume_unwind(panic);
        }
      }
    }
  }

  /// Reserves one unit of capacity for `address` without waiting. `lane` is the stream's lane where
  /// this item opens the stream, as [`reserve`](Self::reserve) says.
  ///
  /// Polls the reserve once with a no-op waker; if the stream's queue has no room, the reserve is
  /// dropped and any stream opened by this call leaves again.
  ///
  /// # Errors
  ///
  /// [`TryRefused::Full`] where the stream's queue has no room now, or [`TryRefused::Refused`]
  /// where the team or stream table refused the address.
  #[expect(
    clippy::result_large_err,
    reason = "the refusal is the cold path, and its type is the public refusal"
  )]
  pub fn try_reserve(
    &self,
    address: &Address<K, C>,
    lane: L,
  ) -> Result<OwnedPermit<I, G, L>, TryRefused> {
    let mut reserve = pin!(self.reserve(address, lane));
    let mut cx = Context::from_waker(Waker::noop());
    match reserve.as_mut().poll(&mut cx) {
      Poll::Ready(Ok(permit)) => Ok(permit),
      Poll::Ready(Err(refused)) => Err(TryRefused::Refused(refused)),
      Poll::Pending => Err(TryRefused::Full),
    }
  }

  /// Ends every open stream under a scope for which `covered` returns `true`, and returns how many
  /// it ended. A stream whose address named no scope is under the latest scope that its key had seen
  /// as it opened, where it had seen one. Each of those scopes is over: [`Producer`] says for how
  /// long an item that comes under one is refused. A scope that no item has named yet is not among
  /// them, whatever `covered` would say of it: an item that comes under it later opens a stream.
  ///
  /// The table's scopes are snapshotted first, and `covered` is called for each scope with no lock
  /// held. A panic in `covered` unwinds out of this call, leaving the table as it was. The closure
  /// itself is dropped on the calling thread.
  ///
  /// This call never waits and may be made from inside another team's downstream mark: while this
  /// team runs, it settles no claim and drops no caller value on the calling thread, leaving that
  /// work to the team's flusher.
  ///
  /// At an aborting stop, or at a graceful stop that lost its last member or had none, items that
  /// this call was still closing as that stop made its last flush (or finished with none) are
  /// settled with no downstream mark — by the finish if this call handed them over after the last
  /// flush, or by this call itself on the calling thread if it found the late-lends list closed.
  /// In the latter case this call also drops those values on the calling thread, possibly after
  /// the stop's report, and the downstream is told neither their `settled` mark nor their stream's
  /// `ended` mark.
  pub fn release(&self, mut covered: impl FnMut(&C) -> bool) -> usize {
    let scopes = self.dir.scopes();
    let mut caught = Vec::new();
    // Another call may have ended these scopes meanwhile, and the snapshot's clones be the last. So
    // the snapshot outlives a panic of the closure's, or of a comparison's, and goes to the team.
    let ended = catch_unwind(AssertUnwindSafe(|| {
      let covered = scopes.covered(|scope| covered(&**scope));
      self.dir.release(&covered, &mut caught)
    }));
    let_go(covered, CallbackKind::Drop, &mut caught);
    self.dir.let_go(scopes, &mut caught);
    self.checks.tell_caught(caught);
    match ended {
      Ok(ended) => ended,
      Err(panic) => resume_unwind(panic),
    }
  }

  /// Gives up the newest open stream of `address`'s key under its scope (or under any scope where
  /// `address` names none), returning whether a stream was found and given up.
  ///
  /// Any permit of that stream still out, and every later reserve of its key under its scope up to
  /// and including the stream's ending item, is refused with
  /// [`Refused::Displaced`]`(`[`Displacement::GivenUp`]`)`; a refused send hands back its item
  /// and claim unsettled. The first item after the ending item, or an item of a later scope, opens
  /// the key's next stream.
  ///
  /// This call never waits and may be made from inside another team's downstream mark: while this
  /// team runs, it settles no claim and drops no caller value on the calling thread, leaving that
  /// work to the team's flusher.
  ///
  /// At an aborting stop, or at a graceful stop that lost its last member or had none, items that
  /// this call was still closing as that stop made its last flush (or finished with none) are
  /// settled with no downstream mark — by the finish if this call handed them over after the last
  /// flush, or by this call itself on the calling thread if it found the late-lends list closed.
  /// In the latter case this call also drops those values on the calling thread, possibly after
  /// the stop's report, and the downstream is told neither their `settled` mark nor their stream's
  /// `ended` mark.
  pub fn give_up(&self, address: &Address<K, C>) -> bool {
    let mut caught = Vec::new();
    let found = self.dir.give_up(address, &mut caught);
    self.checks.tell_caught(caught);
    found
  }

  /// How many streams currently hold an open queue in this team's stream table.
  pub fn open_streams(&self) -> usize {
    self.dir.readings().open
  }

  /// Returns a handle for changing this team's live options, including its starvation policy and
  /// live stream cap.
  ///
  /// The returned handle does not hold the team's input open.
  pub fn live(&self) -> LiveOptions<L> {
    LiveOptions {
      live: crate::LiveOptions::new(Arc::clone(&self.checks.record)),
      policy: self.policy.clone(),
      limits: StdArc::clone(&self.limits),
    }
  }
}

/// Handle for changing a running keyed team's live options, including its per-lane starvation
/// policy and live stream cap.
///
/// A team's own number is read at its next sample; a pass limit and a longest wait by the lists'
/// policy, where a choice made during a change may read some lanes' old numbers; and the stream
/// cap at the next stream opening. This handle is not a producer and does not hold the team's
/// input open.
pub struct LiveOptions<L: TeamLane> {
  live: crate::LiveOptions,
  policy: TeamPolicy<Row<L::N>>,
  limits: StdArc<dyn MaxStreams>,
}

impl<L: TeamLane> LiveOptions<L> {
  /// Sets the consecutive losses at which a member retires, read at the next sample.
  pub fn set_restart_limit(&self, limit: u32) {
    self.live.set_restart_limit(limit);
  }

  /// Sets the wait before the second rebuild in a row, read at the next sample.
  pub fn set_backoff(&self, backoff: Duration) {
    self.live.set_backoff(backoff);
  }

  /// Sets the longest wait before a rebuild, read at the next sample.
  pub fn set_max_backoff(&self, max_backoff: Duration) {
    self.live.set_max_backoff(max_backoff);
  }

  /// Sets how long a member may be silent before a stall notice is reported, or disables the
  /// notice with `None`, read at the next sample.
  pub fn set_stall_notice(&self, notice: Option<Duration>) {
    self.live.set_stall_notice(notice);
  }

  /// Writes the live tier's stall timeout, read at the next sample.
  pub fn set_stall_timeout(&self, timeout: Limit) {
    self.live.set_stall_timeout(timeout);
  }

  /// Clears the live tier's stall timeout so the highest lower tier stands again, read at the
  /// next sample.
  pub fn clear_stall_timeout(&self) {
    self.live.clear_stall_timeout();
  }

  /// Writes the live tier's build timeout, read at the next sample.
  pub fn set_build_timeout(&self, timeout: Limit) {
    self.live.set_build_timeout(timeout);
  }

  /// Clears the live tier's build timeout so the highest lower tier stands again, read at the
  /// next sample.
  pub fn clear_build_timeout(&self) {
    self.live.clear_build_timeout();
  }

  /// Sets `lane`'s pass limit in the lists' starvation policy (`None` removes the limit).
  ///
  /// A choice made during a change may read some lanes' old numbers.
  pub fn set_pass_limit(&self, lane: L, limit: Option<NonZeroU32>) {
    self.policy.set_pass_limit(Row::at(lane.index()), limit);
  }

  /// Sets `lane`'s longest wait in the lists' starvation policy (`None` removes the limit).
  ///
  /// A choice made during a change may read some lanes' old numbers.
  pub fn set_max_wait(&self, lane: L, max_wait: Option<Duration>) {
    self.policy.set_max_wait(Row::at(lane.index()), max_wait);
  }

  /// Sets how many streams may hold an open queue at once (`None` sets no cap), read at the next
  /// stream opening. Does not close streams that are already open.
  pub fn set_max_streams(&self, most: Option<NonZeroUsize>) {
    self.limits.set_max_streams(most);
  }
}

impl<L: TeamLane> Clone for LiveOptions<L> {
  fn clone(&self) -> Self {
    Self {
      live: self.live.clone(),
      policy: self.policy.clone(),
      limits: StdArc::clone(&self.limits),
    }
  }
}

impl<L: TeamLane> fmt::Debug for LiveOptions<L> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("LiveOptions").finish_non_exhaustive()
  }
}

/// Type-erased read-only snapshot view over a keyed team's stream table.
pub(crate) struct KeyedChannelView<K, C, I, G: Claim, S, L: TeamLane, B: Between = Straight> {
  table: StdArc<StreamTable<K, C, I, G, S, L::N, B>>,
  lanes: PhantomData<fn() -> L>,
}

impl<K, C, I, G: Claim, S, L: TeamLane, B: Between> KeyedChannelView<K, C, I, G, S, L, B> {
  /// Wraps `table` for [`Team::snapshot`](crate::Team::snapshot).
  pub(crate) const fn new(table: StdArc<StreamTable<K, C, I, G, S, L::N, B>>) -> Self {
    Self {
      table,
      lanes: PhantomData,
    }
  }
}

impl<K, C, I, G, S, L, B> ChannelSnapshot for KeyedChannelView<K, C, I, G, S, L, B>
where
  K: Eq + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim,
  S: Send + 'static,
  L: TeamLane,
  B: Lifts<I, G> + 'static,
{
  fn snapshot(&self) -> ChannelReadings {
    let (mut streams, handles) = self.table.snapshot_handles();
    let mut lanes = Vec::with_capacity(L::N::USIZE);
    for index in 0..L::N::USIZE {
      if let Some(lane) = L::from_index(index) {
        lanes.push(LaneReading {
          name: lane.as_str(),
          index,
          queued: 0,
          reserved: 0,
          remaining: 0,
          senders_waiting: 0,
        });
      }
    }
    for stream in handles {
      let snap = stream.queue().snapshot();
      let lane_index = stream.lane();
      if let Some(reading) = lanes.iter_mut().find(|lane| lane.index == lane_index) {
        reading.queued = reading.queued.saturating_add(snap.queued(Single));
        reading.reserved = reading.reserved.saturating_add(snap.reserved(Single));
        reading.remaining = reading.remaining.saturating_add(snap.remaining(Single));
        reading.senders_waiting = reading
          .senders_waiting
          .saturating_add(snap.senders_waiting(Single));
      }
      streams.prepared = streams.prepared.saturating_add(stream.prepared());
      discard(stream);
    }
    ChannelReadings {
      suspects: 0,
      lanes,
      streams,
    }
  }
}

/// Outcome of [`reserve_with`]: either a completed reserve result or a caught waker panic to
/// re-raise once the caller has let go of what it holds.
enum ReserveOutcome<I, G: Claim, L: TeamLane> {
  Ready(Result<OwnedPermit<I, G, L>, Refused>),
  Panicked(Box<dyn Any + Send>),
}

/// Shared body of [`Producer::reserve`] and [`Producer::reserve_owned`].
async fn reserve_with<K, C, I, G, L, U>(
  checks: &StdArc<Checks<I>>,
  dir: &StdArc<dyn Directory<K, C, I, G>>,
  placer: &Held<U>,
  token: &Counted,
  address: &Address<K, C>,
  lane: L,
) -> ReserveOutcome<I, G, L>
where
  K: Eq + Hash + Send + Sync + 'static,
  C: Ord + Send + Sync + 'static,
  I: Send + 'static,
  G: Claim,
  L: TeamLane,
  U: Placer<K>,
{
  if checks.record.is_refusing() {
    return ReserveOutcome::Ready(Err(checks.refused()));
  }
  let lane_index = lane.index();
  assert!(
    lane_index < L::N::USIZE,
    "a lane's index is {lane_index}, not below its vocabulary's count ({}), which breaks `Lane`'s \
     contract",
    L::N::USIZE
  );
  let placed = placer
    .get()
    .expect("a producer keeps its placer until it goes")
    .place(address.key(), &Members::of(&**dir));
  let mut caught = Vec::new();
  let mut joining = match dir.join(address, lane_index, placed, &mut caught) {
    Ok(joining) => {
      checks.tell_caught(caught);
      joining
    }
    Err(outcome) => {
      checks.tell_caught(caught);
      return ReserveOutcome::Ready(Err(Refused::of(outcome)));
    }
  };
  let reserve = joining
    .reserve
    .take()
    .expect("a joining reserve holds its channel reserve until polled");
  // `reserved(reserve)` drops before `joining` if this future is dropped while pending, so the
  // channel reserve is always released while `joining.stream` keeps the stream queue alive.
  match reserved(reserve).await {
    Ok(Ok(permit)) => {
      let stream = joining
        .stream
        .take()
        .expect("a joining reserve holds its stream until polled");
      let ends = joining.ends;
      ReserveOutcome::Ready(Ok(OwnedPermit::joined(Joined::new(
        permit,
        stream,
        ends,
        StdArc::clone(checks),
        token.clone(),
      ))))
    }
    Ok(Err(_closed)) => {
      let stream = joining
        .stream
        .take()
        .expect("a joining reserve holds its stream until polled");
      let ends = joining.ends;
      let refused = stream
        .refusal()
        .map_or_else(|| checks.refused(), Refused::of);
      let mut caught = Vec::new();
      stream.unsent(ends, &mut caught);
      checks.tell_caught(caught);
      discard(stream);
      ReserveOutcome::Ready(Err(refused))
    }
    Err(panic) => {
      if let Some(stream) = joining.stream.take() {
        let mut caught = Vec::new();
        stream.unsent(joining.ends, &mut caught);
        checks.tell_caught(caught);
        discard(stream);
      }
      ReserveOutcome::Panicked(panic)
    }
  }
}

impl<K, C, I, G: Claim, L: TeamLane, U> Clone for Producer<K, C, I, G, L, U> {
  fn clone(&self) -> Self {
    Self {
      checks: StdArc::clone(&self.checks),
      dir: StdArc::clone(&self.dir),
      limits: StdArc::clone(&self.limits),
      placer: StdArc::clone(&self.placer),
      policy: self.policy.clone(),
      token: self.token.clone(),
    }
  }
}

impl<K, C, I, G: Claim, L: TeamLane, U> fmt::Debug for Producer<K, C, I, G, L, U> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Producer").finish_non_exhaustive()
  }
}
