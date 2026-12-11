#![allow(dead_code, reason = "driven from step 2")]
//! The cells a generation's member and its supervisor's driver share: one protocol, [`Slot`], and
//! the cells built on it.
//!
//! A cell holds one thing of the member's, which the member takes out for one poll, or one mark,
//! and puts back; the driver can pass it on, and close the cell, whatever the member is doing.

use core::{
  any::Any,
  future::poll_fn,
  mem,
  num::NonZeroUsize,
  panic::AssertUnwindSafe,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{panic::catch_unwind, sync::PoisonError};

use fairlane::{Lane, Policy, Quota, Received, Receiver, RecvManyError};

use crate::{
  CallbackKind,
  claim::{discard, dispose, let_go},
  member::Caught,
  sync::{Arc, AtomicU64, Mutex, Ordering, lock},
};

/// A cell's protocol: a lock of the crate's own around one of four states, empty, resting with a
/// thing, out, and closed.
///
/// - A thing that comes back to a closed cell is handed back, and whoever brought it lets it go: it
///   never comes to rest in a closed cell.
/// - A door that cannot do its work hands its thing back, and changes nothing.
/// - A closed cell stays closed.
/// - No thing is dropped under the lock: every door moves what it takes out of the lock, and hands
///   it to its caller.
/// - No code of a caller's runs under the lock: what `swap_where` and `peek` run there is the
///   crate's own few lines, each of which reads a flag.
/// - A slot that is let go unclosed lets the thing that rests in it go under a catch.
pub(crate) struct Slot<T> {
  state: Mutex<State<T>>,
}

/// A slot's four states.
enum State<T> {
  /// Never filled.
  Empty,
  /// Its thing rests here.
  Resting(T),
  /// Its thing was taken out, and has not come back.
  Out,
  /// Closed: nothing rests here again.
  Closed,
}

/// What a `take` answers.
pub(crate) enum Taken<T> {
  /// It rested here, and is out now.
  Held(T),
  /// Nothing rests here: the cell was never filled, or its thing is out.
  Nothing,
  /// The cell is closed.
  Closed,
}

impl<T> Slot<T> {
  /// An empty slot.
  pub(crate) fn new() -> Self {
    Self {
      state: Mutex::new(State::Empty),
    }
  }

  /// `thing` comes to rest in an empty slot. Any other hands it back.
  pub(crate) fn fill(&self, thing: T) -> Result<(), T> {
    let mut state = lock(&self.state);
    if matches!(*state, State::Empty) {
      *state = State::Resting(thing);
      Ok(())
    } else {
      Err(thing)
    }
  }

  /// Takes out what rests here: the slot reads out until it comes back.
  pub(crate) fn take(&self) -> Taken<T> {
    let mut state = lock(&self.state);
    match mem::replace(&mut *state, State::Out) {
      State::Resting(thing) => Taken::Held(thing),
      State::Out => Taken::Nothing,
      State::Empty => {
        *state = State::Empty;
        Taken::Nothing
      }
      State::Closed => {
        *state = State::Closed;
        Taken::Closed
      }
    }
  }

  /// `thing` comes back, and rests here again. A closed slot hands it back: whoever brought it
  /// lets it go. A slot whose thing is not out hands it back too: its caller's defect.
  pub(crate) fn put(&self, thing: T) -> Result<(), T> {
    let mut state = lock(&self.state);
    if matches!(*state, State::Out) {
      *state = State::Resting(thing);
      return Ok(());
    }
    let closed = matches!(*state, State::Closed);
    drop(state);
    debug_assert!(
      closed,
      "a thing comes back only to the slot it was taken out of"
    );
    Err(thing)
  }

  /// Closes the slot, with what rested here. A slot that is closed already answers `None`.
  pub(crate) fn close(&self) -> Option<T> {
    let state = mem::replace(&mut *lock(&self.state), State::Closed);
    match state {
      State::Resting(thing) => Some(thing),
      State::Empty | State::Out | State::Closed => None,
    }
  }

  /// Where a thing rests, and `when` holds of it: `fresh` rests in its place, and the thing is
  /// answered. Otherwise `fresh` is handed back.
  pub(crate) fn swap_where(&self, fresh: T, when: impl FnOnce(&T) -> bool) -> Result<T, T> {
    let mut state = lock(&self.state);
    let State::Resting(thing) = &mut *state else {
      return Err(fresh);
    };
    if when(thing) {
      Ok(mem::replace(thing, fresh))
    } else {
      Err(fresh)
    }
  }

  /// What rests here, read under the lock with `read`: `None` where nothing rests.
  pub(crate) fn peek<R>(&self, read: impl FnOnce(&T) -> R) -> Option<R> {
    let state = lock(&self.state);
    match &*state {
      State::Resting(thing) => Some(read(thing)),
      State::Empty | State::Out | State::Closed => None,
    }
  }
}

impl<T> Default for Slot<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> Drop for Slot<T> {
  /// Never unwinds: a thing that still rests here is let go under a catch, with nobody to tell. It
  /// is a downstream's clone, which is a caller's value, or a receiver or a wait, whose drop runs
  /// another party's wakers. Nobody shares the slot by now, so its state is read with no lock.
  fn drop(&mut self) {
    let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
    if let State::Resting(thing) = mem::replace(state, State::Closed) {
      discard(thing);
    }
  }
}

/// Where a generation's clone of the downstream rests while no poll of a door, and no mark, has it
/// out; with the word a sample reads, whether a door's wait is parked in that clone.
///
/// The word comes out with the clone, and goes back with it: a mark, or a flush, puts the clone
/// back with the word it found, since neither lets a wait go; and a door's poll with `true` where
/// its `poll_ready` answered `Pending`. A clone that is out, a cell that is empty, and a cell that
/// is closed all read `false`.
pub(crate) struct DownstreamCell<D> {
  slot: Slot<(D, bool)>,
}

impl<D> DownstreamCell<D> {
  /// An empty cell.
  pub(crate) fn new() -> Self {
    Self { slot: Slot::new() }
  }

  /// The enlistment: `clone` rests here, with no wait parked in it.
  pub(crate) fn fill(&self, clone: D) -> Result<(), D> {
    self.slot.fill((clone, false)).map_err(|(clone, _)| clone)
  }

  /// The clone, out for one poll of a door, or for one mark; and whether a wait was parked in it.
  pub(crate) fn take(&self) -> Taken<(D, bool)> {
    self.slot.take()
  }

  /// The clone comes back. `parked`: a door's wait is pending in it.
  pub(crate) fn put(&self, clone: D, parked: bool) -> Result<(), D> {
    self.slot.put((clone, parked)).map_err(|(clone, _)| clone)
  }

  /// Whether a door's wait is parked in the clone that rests here: the word a sample reads.
  pub(crate) fn is_parked(&self) -> bool {
    self.slot.peek(|&(_, parked)| parked).unwrap_or(false)
  }

  /// Where a clone rests with a wait parked in it: `fresh` rests in its place, with none, and the
  /// old one is answered. Otherwise `fresh` is handed back. Either way, what it answers is its
  /// caller's to let go. Where it answers `Ok`, its caller wakes the member, which may have parked
  /// that wait after the reading that called for the pass.
  ///
  /// Its caller makes `fresh` only where [`is_parked`](Self::is_parked) read `true`: so a pass that
  /// finds nothing clones nothing, and no code of the downstream's runs under the cell's lock.
  pub(crate) fn pass_on(&self, fresh: D) -> Result<D, D> {
    self
      .slot
      .swap_where((fresh, false), |&(_, parked)| parked)
      .map(|(old, _)| old)
      .map_err(|(fresh, _)| fresh)
  }

  /// Takes the clone that rests, and closes the cell.
  pub(crate) fn close(&self) -> Option<D> {
    self.slot.close().map(|(clone, _)| clone)
  }
}

impl<D> Default for DownstreamCell<D> {
  fn default() -> Self {
    Self::new()
  }
}

/// Where a pooled generation's receiver rests, with its place in each lane's line while it waits.
/// It is generic over the channel, and knows nothing of what the channel carries.
///
/// What rests is one of two: the receiver; or a parked wait, a future of the crate's own that owns
/// the receiver, a batch and a quota. So no code of a member's holds a receiver, or a wait, between
/// two polls: the cell owns the whole wait, and the driver can pass it on, or close it, whatever the
/// member is doing.
///
/// A parked wait is never dropped before it completes. Whoever lets it go, a pass, a close, a
/// member whose wait comes back to a closed cell, or the cell's own drop, asks it to end and polls
/// it once, so that it ends as a wait that completes does: no code of another party's runs inside
/// an unwind.
pub(crate) struct ReceiverCell<T, L: Lane, Y: Policy<L>> {
  slot: Slot<Resting<T, L, Y>>,
  /// How the cell asks a wait that it lets go to end: made once, with the cell.
  asks: Arc<Asks>,
}

/// What rests in a receiver cell.
enum Resting<T, L: Lane, Y: Policy<L>> {
  /// The receiver, with no wait.
  Receiver(Receiver<T, L, Y>),
  /// A wait for work, parked: it owns the receiver. It was parked with this number, by which its
  /// cell asks it to end.
  Parked(Parked<T, L, Y>, u64),
}

/// A wait for work, parked: a future that owns its receiver, its batch and its quota, and answers
/// all of them back, with how the receive ended.
type Parked<T, L, Y> = Pin<Box<dyn Future<Output = Waited<T, L, Y>> + Send>>;

/// What a parked wait answers: its receiver, its batch, and how its receive ended; and what the
/// receive's drop panicked with, where it did.
struct Waited<T, L: Lane, Y: Policy<L>> {
  receiver: Receiver<T, L, Y>,
  batch: Vec<Received<T, L>>,
  end: End,
  /// The receive's drop leaves the lines a caught panic left it in, and gives again the notice it
  /// held there: it runs another party's waker.
  left: Option<Box<dyn Any + Send>>,
}

/// How a parked wait's receive ended.
enum End {
  /// It answered so.
  Answered(Result<NonZeroUsize, RecvManyError>),
  /// A poll of it panicked, with this.
  Panicked(Box<dyn Any + Send>),
  /// The wait's cell asked it to end: the receive was not polled again.
  Asked,
}

/// How a receiver cell asks a wait that it lets go to end: made once, with the cell, and shared
/// with each wait that the cell parks. Each wait is parked with the next number, counted from 1,
/// and reads, at the top of each of its polls, whether its number is at or below the floor.
///
/// A word that every wait read alike would be read by a wait that the member parks after a pass
/// has taken the old wait out, and before the pass polls it: that wait would end at once. So a
/// wait is asked by its own number. The floor is the highest number that was let go, and 0 while
/// none was: letting the wait numbered `n` go raises it to `n`, and it never falls. A wait is
/// parked only from the receiver that rests in its cell, so every wait numbered below `n` left the
/// cell before wait `n` was parked: it has ended, or is being let go itself. A wait parked later
/// is numbered above `n`, and is not asked.
///
/// The count does not go round within a cell's life: a cell parks one wait at most for each poll
/// of its member, and 2^64 parks is beyond any run. A wait numbered 0 would mean that it went
/// round, which a debug build asserts never comes.
struct Asks {
  /// The number of the next wait to be parked: 1 at first.
  next: AtomicU64,
  /// The highest number of a wait that was let go, 0 while none was. Every wait numbered at or
  /// below it is asked to end.
  floor: AtomicU64,
}

/// How one poll of the wait for work ended, where it did not park.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Took {
  /// The batch holds what a take brought: nothing, where a panic was caught before any item came.
  Work,
  /// The channel is closed, and empty: the end of the member's work.
  Ended,
  /// The cell is closed: the generation was reclaimed.
  Closed,
  /// The cell was never filled, or its receiver is out: nothing was polled.
  Unfilled,
  /// The quota admitted no lane: a defect of the crate's own.
  Defect,
}

impl<T: Send + 'static, L: Lane, Y: Policy<L>> ReceiverCell<T, L, Y> {
  /// An empty cell.
  pub(crate) fn new() -> Self {
    Self {
      slot: Slot::new(),
      asks: Arc::new(Asks {
        next: AtomicU64::new(1),
        floor: AtomicU64::new(0),
      }),
    }
  }

  /// The enlistment: `receiver` rests here. A cell that is not empty hands it back.
  pub(crate) fn fill(&self, receiver: Receiver<T, L, Y>) -> Result<(), Receiver<T, L, Y>> {
    self
      .slot
      .fill(Resting::Receiver(receiver))
      .map_err(|resting| match resting {
        Resting::Receiver(receiver) => receiver,
        Resting::Parked(..) => unreachable!("a refused fill hands back the receiver it was given"),
      })
  }

  /// One poll of the wait for work, into `batch`, which is empty. A take that finds work never
  /// parks; a wait that parks rests here, and is polled again by the next call.
  ///
  /// What another party's waker panicked with, inside a take or where a wait is let go, goes into
  /// `caught`, as a `Waker`: no item is lost by it.
  pub(crate) fn poll_take(
    &self,
    cx: &mut Context<'_>,
    batch: &mut Vec<Received<T, L>>,
    quota: &Quota<L>,
    caught: &mut Vec<Caught>,
  ) -> Poll<Took> {
    debug_assert!(batch.is_empty(), "a take begins with an empty batch");
    match self.slot.take() {
      Taken::Held(Resting::Receiver(receiver)) => self.try_take(cx, receiver, batch, quota, caught),
      Taken::Held(Resting::Parked(wait, number)) => self.poll_wait(cx, wait, number, batch, caught),
      Taken::Nothing => Poll::Ready(Took::Unfilled),
      Taken::Closed => Poll::Ready(Took::Closed),
    }
  }

  /// Lets a parked wait go, and rests `fresh` in its place: the wait's notice, where it held one,
  /// goes to the next receive in line. Answers whether a wait was parked. Where a receiver rests,
  /// or nothing does, `fresh` is let go, and nothing changes. Where it answers `true`, its caller
  /// wakes the member, which may have parked that wait after the reading that called for the pass.
  ///
  /// The wait is let go as [`close`](Self::close) lets it go, and its caller receives the same:
  /// what the receive's drop, or the receiver's, panicked with goes into `caught`, as a `Waker`.
  pub(crate) fn pass_on(&self, fresh: Receiver<T, L, Y>, caught: &mut Vec<Caught>) -> bool {
    let swapped = self.slot.swap_where(Resting::Receiver(fresh), |resting| {
      matches!(resting, Resting::Parked(..))
    });
    match swapped {
      Ok(wait) => {
        self.let_go_of(wait, caught);
        true
      }
      Err(fresh) => {
        self.let_go_of(fresh, caught);
        false
      }
    }
  }

  /// Lets go of what rests, and closes the cell.
  ///
  /// A parked wait is not dropped: it is asked to end, and polled once, here, outside the cell's
  /// lock, so that it ends as a wait that completes does. Its receive is let go under a catch of
  /// its own, inside the wait; then its receiver, and each item of its batch, each under a catch of
  /// its own, outside any unwind. What the receive's drop, or the receiver's, panicked with goes
  /// into `caught`, as a `Waker`, as when a wait completes; what an item's drop panicked with, as
  /// a `Drop`.
  pub(crate) fn close(&self, caught: &mut Vec<Caught>) {
    if let Some(resting) = self.slot.close() {
      self.let_go_of(resting, caught);
    }
  }

  /// Whether a wait for work is parked here.
  pub(crate) fn is_parked(&self) -> bool {
    self
      .slot
      .peek(|resting| matches!(resting, Resting::Parked(..)))
      .unwrap_or(false)
  }

  /// A receiver rests: one take that never waits, and a wait that parks where it found nothing.
  fn try_take(
    &self,
    cx: &mut Context<'_>,
    receiver: Receiver<T, L, Y>,
    batch: &mut Vec<Received<T, L>>,
    quota: &Quota<L>,
    caught: &mut Vec<Caught>,
  ) -> Poll<Took> {
    // A take runs the wakers of the producers it made room for, and raises the first panic of one
    // once all have run: the items it took are in `batch` by then, and the receiver is whole.
    let took = match catch_unwind(AssertUnwindSafe(|| receiver.try_recv_many(batch, quota))) {
      Ok(Ok(0)) => {
        let (wait, number) = park(receiver, mem::take(batch), quota.clone(), &self.asks);
        return self.poll_wait(cx, wait, number, batch, caught);
      }
      Ok(Ok(_)) => Took::Work,
      Ok(Err(RecvManyError::Ended)) => Took::Ended,
      Ok(Err(RecvManyError::EmptyQuota)) => Took::Defect,
      Err(payload) => {
        caught.push(Caught {
          call: CallbackKind::Waker,
          payload,
        });
        Took::Work
      }
    };
    self.rest(
      Resting::Receiver(receiver),
      Poll::Ready(took),
      batch,
      caught,
    )
  }

  /// One poll of a parked wait, which was parked with `number`. `Ready`: its receiver rests here
  /// again, and its batch is the caller's.
  fn poll_wait(
    &self,
    cx: &mut Context<'_>,
    mut wait: Parked<T, L, Y>,
    number: u64,
    batch: &mut Vec<Received<T, L>>,
    caught: &mut Vec<Caught>,
  ) -> Poll<Took> {
    let polled = wait.as_mut().poll(cx);
    let Poll::Ready(waited) = polled else {
      return self.rest(Resting::Parked(wait, number), Poll::Pending, batch, caught);
    };
    // What the wait owned has moved out of it: what is left of it holds nothing.
    drop(wait);
    let Waited {
      receiver,
      batch: taken,
      end,
      left,
    } = waited;
    *batch = taken;
    let took = match end {
      End::Answered(Ok(_)) => Took::Work,
      End::Answered(Err(RecvManyError::Ended)) => Took::Ended,
      End::Answered(Err(RecvManyError::EmptyQuota)) => Took::Defect,
      End::Panicked(payload) => {
        caught.push(Caught {
          call: CallbackKind::Waker,
          payload,
        });
        Took::Work
      }
      // A wait is asked to end only by whoever lets it go, and its member never polls it again.
      // Were one polled, it reads as a take of nothing, which its caller looks at again.
      End::Asked => Took::Work,
    };
    if let Some(payload) = left {
      caught.push(Caught {
        call: CallbackKind::Waker,
        payload,
      });
    }
    self.rest(
      Resting::Receiver(receiver),
      Poll::Ready(took),
      batch,
      caught,
    )
  }

  /// Rests `resting` here again, and answers `answer`. A cell that was closed meanwhile hands it
  /// back: it is let go at once, as [`close`](Self::close) lets it go, and the answer is `Closed`;
  /// but where the batch holds an item, it is still `Work`, and the member's lend meets its closed
  /// claims.
  fn rest(
    &self,
    resting: Resting<T, L, Y>,
    answer: Poll<Took>,
    batch: &[Received<T, L>],
    caught: &mut Vec<Caught>,
  ) -> Poll<Took> {
    let Err(resting) = self.slot.put(resting) else {
      return answer;
    };
    self.let_go_of(resting, caught);
    match answer {
      Poll::Ready(Took::Work) if !batch.is_empty() => Poll::Ready(Took::Work),
      Poll::Ready(Took::Work | Took::Ended | Took::Closed | Took::Unfilled | Took::Defect)
      | Poll::Pending => Poll::Ready(Took::Closed),
    }
  }
}

impl<T, L: Lane, Y: Policy<L>> ReceiverCell<T, L, Y> {
  /// Lets go of what rested here, outside the cell's lock: a receiver under a catch, and a parked
  /// wait as [`finish`](Self::finish) lets it go. What either panicked with goes into `caught`.
  fn let_go_of(&self, resting: Resting<T, L, Y>, caught: &mut Vec<Caught>) {
    match resting {
      Resting::Receiver(receiver) => let_go(receiver, CallbackKind::Waker, caught),
      Resting::Parked(wait, number) => self.finish(wait, number, caught),
    }
  }

  /// Lets go of `wait`, parked with `number`, before it completes. It is asked to end, and polled
  /// once, here, so that it ends as a wait that completes does: its receive is let go under a
  /// catch of its own, inside the wait, while the wait still owns its receiver and its batch. Then
  /// the receiver, and each item of the batch, are let go here, each under a catch of its own. A
  /// wait that was dropped instead would drop its receive in its own drop, and its receiver and its
  /// batch inside the unwind of a receive whose drop panicked.
  ///
  /// What the receiver's drop panicked with goes into `caught`, as a `Waker`; what an item's drop
  /// panicked with, as a `Drop`; and last, what the receive's drop panicked with, as a `Waker`.
  fn finish(&self, mut wait: Parked<T, L, Y>, number: u64, caught: &mut Vec<Caught>) {
    // The wait is polled below, on this thread: it reads the floor this store raised.
    self.asks.floor.fetch_max(number, Ordering::Relaxed);
    let Poll::Ready(waited) = wait.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
      // A wait reads whether it is asked at the top of each of its polls, so none is pending once
      // asked. Were one, it is let go as it stands, under a catch.
      let_go(wait, CallbackKind::Waker, caught);
      return;
    };
    // What the wait owned has moved out of it: what is left of it holds nothing.
    drop(wait);
    let Waited {
      receiver,
      batch,
      end,
      left,
    } = waited;
    let_go(receiver, CallbackKind::Waker, caught);
    for received in batch {
      let_go(received, CallbackKind::Drop, caught);
    }
    // An asked wait ends `Asked`, with nothing to answer; were its end a panic's, that payload is
    // kept all the same.
    if let End::Panicked(payload) = end {
      caught.push(Caught {
        call: CallbackKind::Waker,
        payload,
      });
    }
    if let Some(payload) = left {
      caught.push(Caught {
        call: CallbackKind::Waker,
        payload,
      });
    }
  }
}

impl<T: Send + 'static, L: Lane, Y: Policy<L>> Default for ReceiverCell<T, L, Y> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T, L: Lane, Y: Policy<L>> Drop for ReceiverCell<T, L, Y> {
  /// Never unwinds: what still rests here is let go as `close` lets it go, a parked wait asked to
  /// end and polled once, each part under a catch of its own, with nobody to tell. Its slot then
  /// reads closed, and lets nothing go.
  fn drop(&mut self) {
    if let Some(resting) = self.slot.close() {
      let mut caught = Vec::new();
      self.let_go_of(resting, &mut caught);
      for caught in caught {
        dispose(caught.payload);
      }
    }
  }
}

/// The wait for work, parked over `receiver`, `batch` and `quota`, which it owns.
///
/// `fairlane` runs, inside a take, the wakers of the producers the take made room for, and raises a
/// waker's panic again once every waker has run; the items it took stay in the batch it was
/// handed. So the wait polls its receive under a catch, and ends with its receiver, its batch and
/// what it caught, whatever a waker did: written as a receive awaited plainly, it would drop its
/// batch in its own unwind.
///
/// A panic that a poll raises once its receive is back in its lines, as a dropped waker's can,
/// leaves the receive there; its drop then leaves them, and gives again the notice it held, which
/// runs another party's waker too. So the receive is dropped under a catch of its own, while the
/// wait still owns its receiver and its batch, and what that drop panicked with comes back beside
/// them.
///
/// The wait is parked with the next number of `asks`, which it answers beside itself. A wait that
/// reads, at the top of a poll, that its number is at or below the floor was asked to end by
/// whoever lets it go: it polls its receive no more, and ends as above.
fn park<T: Send + 'static, L: Lane, Y: Policy<L>>(
  receiver: Receiver<T, L, Y>,
  mut batch: Vec<Received<T, L>>,
  quota: Quota<L>,
  asks: &Arc<Asks>,
) -> (Parked<T, L, Y>, u64) {
  let number = asks.next.fetch_add(1, Ordering::Relaxed);
  debug_assert_ne!(number, 0, "the count of a cell's waits went round");
  let asks = Arc::clone(asks);
  let wait: Parked<T, L, Y> = Box::pin(async move {
    let mut receive = receiver.recv_many(&mut batch, quota);
    // The catch wraps one poll of the receive alone: every item the receive took stays in
    // `batch`, whatever the poll raised.
    let end = poll_fn(|cx| {
      if asks.floor.load(Ordering::Relaxed) >= number {
        return Poll::Ready(End::Asked);
      }
      match catch_unwind(AssertUnwindSafe(|| Pin::new(&mut receive).poll(cx))) {
        Ok(Poll::Pending) => Poll::Pending,
        Ok(Poll::Ready(answer)) => Poll::Ready(End::Answered(answer)),
        Err(payload) => Poll::Ready(End::Panicked(payload)),
      }
    })
    .await;
    // The closure owns the receive alone, whose drop leaves the receiver and the batch whole.
    let left = catch_unwind(AssertUnwindSafe(move || drop(receive))).err();
    Waited {
      receiver,
      batch,
      end,
      left,
    }
  });
  (wait, number)
}

#[cfg(all(test, not(loom)))]
mod tests;
