//! Where a member's turns come from: the seam between a member's loop and its team's shape.
//!
//! A [`Loop`](crate::member::Loop) is the same machine for every team. What a take brings, what it
//! lends its body beside the items, and what follows a turn, are its [`Intake`]'s: a pooled team's
//! member takes a batch from its team's channel, a keyed team's checks out one stream, and a
//! pipelined team's also prepares items ahead.

use core::{
  convert::Infallible,
  task::{Context, Poll},
};

use fairlane::Policy;
use hybrid_array::ArraySize;

use crate::{
  CallbackKind, Claim, Displacement, TeamLane,
  acts::Acts,
  cell::{ReceiverCell, Took},
  claim::let_go,
  entry::Kept,
  held::Held,
  ledger::TurnKind,
  member::{Caught, Filed, Opened},
  pooled::{Band, Banded, Batch, Caps, LiveQuota},
  sync::Arc,
};

/// A member's source of turns.
pub(crate) trait Intake: 'static {
  /// The payload of an item.
  type Item: Send + 'static;
  /// The claim of an item.
  type Claim: Claim;
  /// What the body keeps for a stream; `()` where the team has none.
  type Stream;
  /// How many lanes the caller's vocabulary has: what an item is filed under names one of them.
  type Lanes: ArraySize;
  /// What the body's `prepare` makes of an item, or the fault it ended in, on its way from one
  /// member to another; `Infallible` where the body has no such stage.
  type Made: Send;
  /// What the member's thread, or its task, makes its intake from.
  type Seed: Send + 'static;

  /// Whether its turns work a stream's items: only then does the member take the steps that a
  /// stream's turn ends in.
  const STREAMS: bool;

  /// The intake that `seed` makes, on the member's own thread: what it keeps need not be `Send`
  /// there.
  fn new(seed: Self::Seed) -> Self;

  /// One poll of the wait for work. What a take brought rests in the intake until it is
  /// [opened](Self::open).
  fn poll_take(&mut self, cx: &mut Context<'_>, caught: &mut Vec<Caught>) -> Poll<Took>;

  /// Whether a take rests here, not opened yet.
  fn holds(&self) -> bool;

  /// Opens what the take brought into the member's hands, and answers the kind of the turn that it
  /// makes. It runs the crate's own lines alone, with no code of a caller's.
  fn open(&mut self, into: &mut Opened<'_, Self::Item, Self::Claim>) -> TurnKind;

  /// The state of the stream in hand, made where there is none yet. `None`: its `Default` panicked,
  /// which `caught` is told; or no stream is in hand, as in a `prepare`.
  fn stream(&mut self, caught: &mut Vec<Caught>) -> Option<&mut Self::Stream>;

  /// What the turn's item was prepared to, for the `advance` that is called now. It is answered
  /// once.
  fn lent(&mut self) -> Option<Self::Made> {
    None
  }

  /// The turn's `prepare` returned `made`, which is kept until its item rests. Whether the body
  /// said `Ok`.
  fn keep(&mut self, made: Self::Made) -> bool {
    let _ = made;
    debug_assert!(false, "a body of one stage prepares nothing");
    true
  }

  /// The turn's item goes back into its stream's window: with what [`keep`](Self::keep) kept, or,
  /// with `prepared` false, to be prepared once more. A stream that was closed since takes nothing
  /// in: the item is handed over, and reads what closed the stream.
  fn rest(
    &mut self,
    (item, claim, origin): Kept<Self::Item, Self::Claim>,
    prepared: bool,
    acts: &mut dyn Acts<Self::Claim>,
  ) {
    let _ = prepared;
    debug_assert!(false, "an item of a body of one stage rests in no window");
    let_go(claim, CallbackKind::Drop, acts.caught());
    let_go(item, CallbackKind::Drop, acts.caught());
    let_go(origin, CallbackKind::Drop, acts.caught());
  }

  /// The turn that ended worked an item, which was filed under `filed`: so is what its stream's
  /// `finish` sends, until the next one is worked. What it replaces is let go under a catch.
  fn worked(&mut self, filed: Filed<<Self::Claim as Claim>::Origin>, caught: &mut Vec<Caught>);

  /// What a `finish` is lent: its stream's state, and what the stream's last worked item was filed
  /// under. `None`: no `finish` is owed.
  fn finishing(&mut self) -> Option<Finishing<'_, Self>>;

  /// The turn has ended, or a `finish`: the stream in hand is interrupted where the turn gave a
  /// `cause`, and then checked in.
  fn boundary(&mut self, cause: Option<Displacement>, acts: &mut dyn Acts<Self::Claim>);

  /// The member lets go of every stream's state that it keeps, and of what a `finish` would have
  /// been filed under, each under a catch, and tells nobody.
  fn let_go(&mut self, caught: &mut Vec<Caught>);
}

/// What a `finish` is lent, out of the intake `N`: its stream's state, and what the stream's last
/// worked item was filed under.
pub(crate) type Finishing<'a, N> = (
  &'a mut <N as Intake>::Stream,
  &'a Filed<<<N as Intake>::Claim as Claim>::Origin>,
);

/// The receiver cell that a pooled member's intake shares with its supervisor's driver.
pub(crate) type LoopReceiver<I, G, L, Y> = Arc<ReceiverCell<Banded<I, G, L>, Band<L>, Y>>;

/// What a pooled member's intake is made from.
pub(crate) struct PooledSeed<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> {
  /// The generation's receiver cell.
  pub(crate) receiver: LoopReceiver<I, G, L, Y>,
  /// The team's live batch caps.
  pub(crate) caps: Arc<Caps<L>>,
}

/// A pooled member's intake: batches of its team's channel, through its generation's receiver cell.
pub(crate) struct PooledIntake<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> {
  receiver: LoopReceiver<I, G, L, Y>,
  caps: Arc<Caps<L>>,
  quota: LiveQuota<L>,
  batch: Batch<I, G, L>,
  /// What the last item that this member worked was filed under. Held: its drop is a caller's.
  last: Held<Filed<G::Origin>>,
  /// Whether the channel's end was read: it is asked no more, and the member's `finish` follows,
  /// where it worked an item.
  ended: bool,
  /// What a pooled body is lent in the place of a stream's state.
  stream: (),
}

impl<I: Send + 'static, G: Claim, L: TeamLane, Y: Policy<Band<L>>> Intake
  for PooledIntake<I, G, L, Y>
{
  type Item = I;
  type Claim = G;
  type Stream = ();
  type Lanes = L::N;
  type Made = Infallible;
  type Seed = PooledSeed<I, G, L, Y>;

  const STREAMS: bool = false;

  fn new(PooledSeed { receiver, caps }: Self::Seed) -> Self {
    let quota = LiveQuota::new(&caps);
    Self {
      receiver,
      caps,
      quota,
      batch: Vec::new(),
      last: Held::empty(),
      ended: false,
      stream: (),
    }
  }

  fn poll_take(&mut self, cx: &mut Context<'_>, caught: &mut Vec<Caught>) -> Poll<Took> {
    if !self.ended {
      let (version, quota) = self.quota.take(&self.caps);
      let polled = self
        .receiver
        .poll_take(cx, &mut self.batch, quota, version, caught);
      if polled != Poll::Ready(Took::Ended) {
        return polled;
      }
      self.ended = true;
    }
    Poll::Ready(if self.last.get().is_some() {
      Took::Finish
    } else {
      Took::Ended
    })
  }

  fn holds(&self) -> bool {
    !self.batch.is_empty()
  }

  fn open(&mut self, into: &mut Opened<'_, I, G>) -> TurnKind {
    open_batch(&mut self.batch, into)
  }

  fn stream(&mut self, _caught: &mut Vec<Caught>) -> Option<&mut ()> {
    Some(&mut self.stream)
  }

  fn worked(&mut self, filed: Filed<G::Origin>, caught: &mut Vec<Caught>) {
    if let Some(before) = self.last.replace(filed) {
      before.let_go(caught);
    }
  }

  fn finishing(&mut self) -> Option<Finishing<'_, Self>> {
    Some((&mut self.stream, self.last.get()?))
  }

  /// A pooled member comes here behind its `finish` alone, or in its place: no other one follows.
  fn boundary(&mut self, _cause: Option<Displacement>, acts: &mut dyn Acts<G>) {
    self.let_go(acts.caught());
  }

  fn let_go(&mut self, caught: &mut Vec<Caught>) {
    if let Some(filed) = self.last.take() {
      filed.let_go(caught);
    }
  }
}

#[cfg(test)]
impl<I, G: Claim, L: TeamLane, Y: Policy<Band<L>>> PooledIntake<I, G, L, Y> {
  /// What the last item that this member worked was filed under.
  #[cfg(not(loom))]
  pub(crate) const fn last(&self) -> Option<&Filed<G::Origin>> {
    self.last.get()
  }

  /// How many items and suspects of the take that rests here are not lent yet.
  pub(crate) fn taken(&self) -> usize {
    self
      .batch
      .iter()
      .filter(|received| !matches!(received.item(), Banded::Wake))
      .count()
  }
}

/// Opens what a take of a pooled team's channel brought. A suspect's turn keeps its lost batch; a
/// work item's guard is told its first place, in the caller's lane it was reserved in. A wake token
/// carries nothing, and is let go.
pub(crate) fn open_batch<I, G: Claim, L: TeamLane>(
  batch: &mut Batch<I, G, L>,
  into: &mut Opened<'_, I, G>,
) -> TurnKind {
  let mut kind = TurnKind::Fresh;
  for received in batch.drain(..) {
    let ordinal = received.ordinal();
    let (envelope, lane) = match received.into_item() {
      Banded::Work(lane, envelope) => (envelope, Some(lane)),
      Banded::Suspect(envelope) => {
        kind = TurnKind::Suspect;
        into.suspect(envelope.batch().cloned());
        (envelope, None)
      }
      #[cfg(test)]
      Banded::Wake => continue,
    };
    let (item, mut guard, origin) = envelope.open();
    if let Some(lane) = lane {
      guard.receive(lane, ordinal);
    }
    into.push(item, guard, origin);
  }
  kind
}
