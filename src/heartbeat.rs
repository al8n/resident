#![allow(dead_code, reason = "shared heartbeat and run words")]
//! A member's heartbeat, which it writes and its supervisor's driver fences; and what one sample
//! reads of a member: its heartbeat, its run word, and where it stood.

use fairlane::Moment;

use crate::{
  Activity, Generation, Member,
  ledger::Stage,
  sync::{AtomicU64, Ordering},
};

/// The count of a heartbeat's word: its 57 lowest bits.
const COUNT: u64 = (1 << 57) - 1;
/// The fence's mark, which only the supervisor's driver sets.
const MARK: u64 = 1 << 57;
/// Whether a door is open.
const DOOR: u64 = 1 << 58;
/// Whether a call into the body is running.
const CALL: u64 = 1 << 59;
/// Where the stage begins: two bits, for none, `work`, `prepare` and `advance`.
const STAGE: u32 = 60;
/// Where the activity begins: the two highest bits.
const ACTIVITY: u32 = 62;

/// A member's write met the fence's mark, and wrote nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Fenced;

/// One generation's heartbeat: the word its member writes, and its supervisor's driver reads and
/// fences.
///
/// The member writes through its [`Beat`], which keeps the word it last wrote: each write is ONE
/// compare-and-swap from that word to the next, with the count one more, so the member reads the
/// shared word at no other time. Only the fence can make such a swap fail: the driver's
/// [`fence`](Self::fence) swaps the mark into the word that two samples read, and the mark is never
/// cleared. So no word of a generation is written twice, and a fence that wins is final: from the
/// member's next write, every write answers [`Fenced`] and writes nothing.
///
/// Every ordering of the shared word is `SeqCst`.
pub(crate) struct Heartbeat {
  word: AtomicU64,
}

impl Heartbeat {
  /// A build's word, [`Reading::BUILD`], with no mark. It is no `const fn`: loom's atomics have no
  /// `const` constructor.
  pub(crate) fn new() -> Self {
    Self {
      word: AtomicU64::new(word(Reading::BUILD)),
    }
  }

  /// Writes what the member is doing: `activity`, in `stage`, with its call bit and its door bit,
  /// and the count one more than `beat`'s.
  ///
  /// # Errors
  ///
  /// [`Fenced`]: the word holds the fence's mark. Nothing is written, and `beat` keeps its word.
  pub(crate) fn set(
    &self,
    beat: &Beat,
    activity: Activity,
    stage: Option<Stage>,
    call: bool,
    door: bool,
  ) -> Result<(), Fenced> {
    let kept = beat.kept.load(Ordering::Relaxed);
    let next = Reading {
      activity,
      stage,
      call,
      door,
      count: next_count(kept),
    };
    self.write(beat, kept, word(next))
  }

  /// Moves the count: `beat`'s word, with the count one more.
  ///
  /// # Errors
  ///
  /// [`Fenced`], as [`set`](Self::set) answers it.
  pub(crate) fn progress(&self, beat: &Beat) -> Result<(), Fenced> {
    let kept = beat.kept.load(Ordering::Relaxed);
    self.write(beat, kept, (kept & !COUNT) | next_count(kept))
  }

  /// Swaps `next` in from `kept`, the word that `beat` keeps, and keeps `next` there where the swap
  /// won. A swap that fails met the fence: the member is the word's one other writer.
  fn write(&self, beat: &Beat, kept: u64, next: u64) -> Result<(), Fenced> {
    match self
      .word
      .compare_exchange(kept, next, Ordering::SeqCst, Ordering::SeqCst)
    {
      Ok(_) => {
        beat.kept.store(next, Ordering::Relaxed);
        Ok(())
      }
      Err(found) => {
        debug_assert_eq!(
          found,
          kept | MARK,
          "only the fence makes a member's write fail"
        );
        Err(Fenced)
      }
    }
  }

  /// What the word reads. A reading never holds the mark: [`is_fenced`](Self::is_fenced) answers
  /// it.
  pub(crate) fn read(&self) -> Reading {
    reading(self.word.load(Ordering::SeqCst))
  }

  /// Whether the word holds the fence's mark.
  pub(crate) fn is_fenced(&self) -> bool {
    self.word.load(Ordering::SeqCst) & MARK != 0
  }

  /// Swaps the mark in where the word reads `from` and holds no mark. Answers whether the swap won:
  /// where it did, the member's next write is refused, and so is every write after it.
  pub(crate) fn fence(&self, from: Reading) -> bool {
    let from = word(from);
    self
      .word
      .compare_exchange(from, from | MARK, Ordering::SeqCst, Ordering::SeqCst)
      .is_ok()
  }
}

impl Default for Heartbeat {
  fn default() -> Self {
    Self::new()
  }
}

/// The word a member last wrote into its heartbeat, which the member keeps: every write swaps from
/// it, and it answers the member's own readings with no load of the shared word.
///
/// It is not `Clone`: a generation has one. One thread at a time uses it, the one that polls the
/// member, so it is read and written `Relaxed`; a later poll on another thread reads what the
/// runtime's own hand-over ordered. It is an atomic, and not a plain word, because a task has two
/// writers on that one thread: its machine with its doors, and the write that begins a poll inside
/// a call, which is made while the body's future holds those doors.
pub(crate) struct Beat {
  kept: AtomicU64,
}

impl Beat {
  /// The word a heartbeat starts with: [`Reading::BUILD`].
  pub(crate) fn new() -> Self {
    Self {
      kept: AtomicU64::new(word(Reading::BUILD)),
    }
  }

  /// The word the member last wrote: its activity, its stage, its call bit, its door bit and its
  /// count.
  pub(crate) fn reading(&self) -> Reading {
    reading(self.kept.load(Ordering::Relaxed))
  }
}

impl Default for Beat {
  fn default() -> Self {
    Self::new()
  }
}

/// The woken mark of a run word: its highest bit.
const WOKEN: u64 = 1 << 63;
/// The in-a-poll mark of a run word.
const IN_POLL: u64 = 1 << 62;
/// The count of polls: a run word's 62 lowest bits.
const POLLS: u64 = IN_POLL - 1;

/// One generation's run word, beside its heartbeat and no part of it: the woken mark, the
/// in-a-poll mark, and a count of polls.
///
/// It has two writers of its own. Whoever wakes the member sets the woken mark; the member alone
/// writes the rest. A poll's first act, before any look, is [`enter`](Self::enter): one update that
/// clears the woken mark, sets the in-a-poll mark and moves the count. Its last is
/// [`leave`](Self::leave), which clears the in-a-poll mark and leaves the woken mark as it finds
/// it: a wake that lands inside a poll asks for that member's next poll.
///
/// Every ordering of the word is `SeqCst`. The count goes round after 2^62 polls of one generation,
/// which is beyond any run.
pub(crate) struct RunWord {
  word: AtomicU64,
}

impl RunWord {
  /// A word that reads no wake, no poll, and a count of zero. It is no `const fn`: loom's atomics
  /// have no `const` constructor.
  pub(crate) fn new() -> Self {
    Self {
      word: AtomicU64::new(0),
    }
  }

  /// The member is woken: one `fetch_or` of the woken mark.
  pub(crate) fn wake(&self) {
    self.word.fetch_or(WOKEN, Ordering::SeqCst);
  }

  /// A poll begins, as its first act and before any look: ONE update clears the woken mark, sets
  /// the in-a-poll mark, and moves the count.
  pub(crate) fn enter(&self) {
    self
      .word
      .update(Ordering::SeqCst, Ordering::SeqCst, |word| {
        IN_POLL | ((word & POLLS).wrapping_add(1) & POLLS)
      });
  }

  /// The poll ends: one `fetch_and` clears the in-a-poll mark, and leaves the woken mark as it
  /// finds it.
  pub(crate) fn leave(&self) {
    self.word.fetch_and(!IN_POLL, Ordering::SeqCst);
  }

  pub(crate) fn read(&self) -> Run {
    let word = self.word.load(Ordering::SeqCst);
    Run {
      woken: word & WOKEN != 0,
      in_poll: word & IN_POLL != 0,
      polls: word & POLLS,
    }
  }

  /// Whether the woken mark is set: what a park reads before it sleeps.
  pub(crate) fn is_woken(&self) -> bool {
    self.word.load(Ordering::SeqCst) & WOKEN != 0
  }
}

impl Default for RunWord {
  fn default() -> Self {
    Self::new()
  }
}

/// The count after the one that `kept` holds: one more, in the 57 bits a word keeps. It goes round
/// after 2^57 writes of one generation, which is beyond any run; a debug build asserts that it does
/// not.
fn next_count(kept: u64) -> u64 {
  let count = kept & COUNT;
  debug_assert!(count < COUNT, "a generation's heartbeat went round");
  count.wrapping_add(1) & COUNT
}

/// `reading`'s word, with no mark. A count past 57 bits is cut to them.
const fn word(reading: Reading) -> u64 {
  let activity: u64 = match reading.activity {
    Activity::Idle => 0,
    Activity::Working => 1,
    Activity::Emitting => 2,
    Activity::Requesting => 3,
  };
  let stage: u64 = match reading.stage {
    None => 0,
    Some(Stage::Work) => 1,
    Some(Stage::Prepare) => 2,
    Some(Stage::Advance) => 3,
  };
  let call = if reading.call { CALL } else { 0 };
  let door = if reading.door { DOOR } else { 0 };
  (activity << ACTIVITY) | (stage << STAGE) | call | door | (reading.count & COUNT)
}

/// What `word` reads, its mark left out.
const fn reading(word: u64) -> Reading {
  let activity = match (word >> ACTIVITY) & 0b11 {
    0 => Activity::Idle,
    1 => Activity::Working,
    2 => Activity::Emitting,
    _ => Activity::Requesting,
  };
  let stage = match (word >> STAGE) & 0b11 {
    0 => None,
    1 => Some(Stage::Work),
    2 => Some(Stage::Prepare),
    _ => Some(Stage::Advance),
  };
  Reading {
    activity,
    stage,
    call: word & CALL != 0,
    door: word & DOOR != 0,
    count: word & COUNT,
  }
}

/// What one reading of a member's heartbeat says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Reading {
  /// What the member is doing.
  pub(crate) activity: Activity,
  /// The stage it names: in a call, and through the drop of a state that stage lost.
  pub(crate) stage: Option<Stage>,
  /// Whether a call into the body is running.
  pub(crate) call: bool,
  /// Whether a door is open. The stall watch reads it for one thing: whom a fence blames. The
  /// pass-on of what a member's waits had parked reads the cells' own word, `Sample::parked`.
  pub(crate) door: bool,
  /// Its count of progress.
  pub(crate) count: u64,
}

impl Reading {
  /// What a build's word starts as: `Working`, in no stage, in no call, with a count of zero.
  pub(crate) const BUILD: Self = Self {
    activity: Activity::Working,
    stage: None,
    call: false,
    door: false,
    count: 0,
  };
}

/// What one reading of a generation's run word says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Run {
  /// Whether the member was woken, and has not begun a poll since.
  pub(crate) woken: bool,
  /// Whether the member is inside a poll.
  pub(crate) in_poll: bool,
  /// Its count of polls.
  pub(crate) polls: u64,
}

/// The last reading of one generation's heartbeat, and when it was first seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Seen {
  /// The generation whose word was read.
  pub(crate) generation: Generation,
  /// What the word read.
  pub(crate) heartbeat: Reading,
  /// When a sample first read it.
  pub(crate) at: Moment,
}

/// What one sample read of one member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Sample {
  /// The generation whose words were read.
  pub(crate) member: Member,
  /// Its heartbeat.
  pub(crate) heartbeat: Reading,
  /// Its run word.
  pub(crate) run: Run,
  /// Whether a door's wait, or a wait for a flush, is parked in one of its cells: the downstream
  /// cell's word, or a reserve in its request cell, also one that a let-go door left there.
  pub(crate) parked: bool,
  /// Its count of turns and `finish`es: each has a working time of its own.
  pub(crate) turns: u64,
  /// What its claims held.
  pub(crate) in_hand: usize,
}

/// Where a member stood through a proof's last sample period, by its run word.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Standing {
  /// Woken, and not run: no poll began.
  Woken,
  /// Inside one poll that did not return.
  InPoll,
  /// Parked: neither woken nor inside a poll.
  Parked,
  /// Running: a poll began within the period.
  Running,
}

impl Standing {
  /// Where a member stood between two readings of its run word, one period apart. On one count of
  /// polls: woken and outside a poll at both is `Woken`; inside a poll at both is `InPoll`; any
  /// other marks are `Parked`. On another count it is `Running`.
  pub(crate) const fn between(before: Run, after: Run) -> Self {
    if before.polls != after.polls {
      Self::Running
    } else if before.in_poll && after.in_poll {
      Self::InPoll
    } else if before.woken && !before.in_poll && after.woken && !after.in_poll {
      Self::Woken
    } else {
      Self::Parked
    }
  }
}

#[cfg(test)]
mod tests;
