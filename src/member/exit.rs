//! The exit guard of a member's frame: sends the generation's end fact as its last drop.

use futures_channel::mpsc::UnboundedSender;

use super::asking::End;
use crate::{
  Member,
  driver::{Words, send_end},
  fact::Fact,
  held::Held,
  supervisor::MemberKind,
  sync::Arc,
};

/// What tells the supervisor that a member is gone: the first value of a member's frame, so the
/// last to drop. Its drop sends the member's end fact, where it has one, as its last act.
///
/// It is told one of three things, or nothing:
/// - a stated end, [`stated`](Self::stated): the fact that the member's loop hands it, which it
///   sends;
/// - an end with nothing to say, [`quiet`](Self::quiet): the member was reclaimed at a stop, with no
///   fence, and the supervisor has finished with it. It sends nothing;
/// - a crash, [`crashed`](Self::crashed): the loop's catch caught one. It sends `Crashed`.
///
/// Untold, it was dropped with its member's future, from outside. It then reads its heartbeat's
/// mark: with the mark, it sends `Crashed`; with none, nothing at all, since the runtime is
/// stopping, or a stop's grace has let the task go. A thread is never dropped from outside, so a
/// thread's untold guard sends `Crashed`, mark or none. A send that finds the supervisor gone is
/// let go.
pub(crate) struct ExitGuard {
  /// Held, so that the release of the member's sender, which can wake the supervisor's receiver,
  /// never unwinds.
  facts: Held<UnboundedSender<Fact>>,
  member: Member,
  kind: MemberKind,
  words: Arc<Words>,
  told: Option<Told>,
}

/// What an exit guard was told.
enum Told {
  /// A stated end: the fact it sends.
  Stated(Fact),
  /// An end with nothing to say.
  Quiet,
  /// A crash.
  Crash,
}

impl ExitGuard {
  /// The exit guard of `member`, a member of `kind`, whose end fact goes to `facts`, and whose
  /// heartbeat is among `words`. It is told nothing yet.
  pub(crate) fn new(
    facts: UnboundedSender<Fact>,
    member: Member,
    kind: MemberKind,
    words: Arc<Words>,
  ) -> Self {
    Self {
      facts: Held::new(facts),
      member,
      kind,
      words,
      told: None,
    }
  }

  /// A stated end: `fact` is sent at the guard's drop. Every end fact is told so: `Lost`,
  /// `Unbuilt`, `Exited`, `Late`, and the `Crashed` of a task that met the fence.
  pub(crate) fn stated(&mut self, fact: Fact) {
    self.told = Some(Told::Stated(fact));
  }

  /// An end with nothing to say: nothing is sent.
  pub(crate) fn quiet(&mut self) {
    self.told = Some(Told::Quiet);
  }

  /// A crash: `Crashed` is sent.
  pub(crate) fn crashed(&mut self) {
    self.told = Some(Told::Crash);
  }

  /// Tells the guard how its member's loop ended.
  pub(crate) fn tell(&mut self, end: End) {
    match end {
      End::Stated(fact) => self.stated(fact),
      End::Quiet => self.quiet(),
      End::Crash => self.crashed(),
    }
  }
}

impl Drop for ExitGuard {
  /// Never unwinds: the fact is the crate's own, and its send, whose wake is the runtime's, is
  /// made under a catch.
  fn drop(&mut self) {
    let crashed = Fact::Crashed(self.member);
    let fact = match self.told.take() {
      Some(Told::Stated(fact)) => Some(fact),
      Some(Told::Quiet) => None,
      Some(Told::Crash) => Some(crashed),
      None => match self.kind {
        MemberKind::Thread => Some(crashed),
        MemberKind::Task => self.words.heartbeat().is_fenced().then_some(crashed),
      },
    };
    if let Some(fact) = fact {
      send_end(&self.facts, fact);
    }
  }
}
