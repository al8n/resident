# Changelog

All notable changes to this crate are documented here. The project follows semantic versioning;
before 1.0, a minor bump (0.x to 0.y) signals a breaking change.

New entries go under `## Unreleased`. A release renames that section to `## X.Y.Z (YYYY-MM-DD)` and
opens a new, empty `## Unreleased` above it. `ci/changelog.sh` checks this structure on every pull
request, and `release.yml` publishes the released section as the GitHub Release notes.

## Unreleased

## 0.1.0 (2026-12-29)

### Teams

- Pooled teams: `pooled::threads` and `pooled::tasks`, `Parts`, `Staffed`, `pooled::Producer`,
  `Permit`, and `OwnedPermit` build and feed a team of resident OS threads or async runtime tasks
  over `fairlane` 0.2 lanes (`resident::fairlane`, with its `parking_lot` feature) using `Build`,
  `Work`, and `Turn`, or `AsyncBuild`, `AsyncWork`, and `AsyncTurn`.
- Keyed teams: `keyed::threads` and `keyed::tasks`, `keyed::Producer` (`reserve`, `reserve_owned`,
  `try_reserve`, `release`, `give_up`, `open_streams`, `live`), `keyed::Address`,
  `keyed::Partitioner`, `Placer`, `Pull`, `Members`, `Mobility`, `Movable`, `Pinned`,
  `keyed::LiveOptions`, `Turn::give_up_stream`, `AsyncTurn::give_up_stream`, and keyed stream
  readings in `Snapshot` run each key's stream items one at a time in order on one stream state
  (`Send` for task teams even when pinned).
- Released scopes: `with_released_scopes` and `released_scopes` on `keyed::Options` and
  `pipelined::Options`, with `DEFAULT_RELEASED_SCOPES` (1024), remember released scopes and refuse
  items sent under them regardless of key.
- Pipelined teams: `pipelined::threads` and `pipelined::tasks`, `Pipelined`, `AsyncPipelined`,
  `pipelined::Turn`, `pipelined::AsyncTurn`, and `pipelined::Options` work each keyed stream item
  in two stages — `prepare` on any free member up to the stream's window and `advance` on the
  stream's owner in stream order — with `Snapshot::preparable` and `Snapshot::prepared`.

### Turns, outputs, and downstream

- Turn doors: `Turn::emit`, `Turn::is_stopping`, `Turn::is_given_up`, and `Turn::answer`, with
  awaited counterparts on `AsyncTurn` plus `AsyncTurn::stopping`. Awaited turn doors are safe to
  drop while pending: a door left unpolled loses its place in line without blaming the body, while
  a body that hangs beside its door is fenced as stalled.
- Delivery and displacement: `EmitError::GivenUp` and `Displacement::Undelivered` cover items given
  up at a stop, closed downstream, or closed cell (refusing later answers, with body panics beside
  such items blaming nobody); `Displacement::GivenUp` covers streams given up by their producer,
  body, or team.
- Downstream contract: `Downstream::poll_ready` returns `Poll<Result<(), DownstreamClosed<()>>>`
  with `From<fairlane::Closed> for DownstreamClosed<()>`. A downstream that answers closed closes
  the item's lane alone so other lanes continue; a wholly closed downstream is asked once per lane.
  `Downstream::settled` delivers `Fate::Whole` or `Fate::GivenUp(OutcomeKind)` once after the
  claim is settled and every output and other mark has left.
- Panic isolation: `CallbackKind::{PollReady, Send, Clone, StreamDefault}` report caught panics in
  downstream calls and stream-state `Default` to the observer, giving up the affected item without
  blaming the member and refreshing the member's downstream clone.
- `Reorder` and `Arrival`: a `Downstream` wrapper that delivers a pooled team's outputs and
  `settled` marks in commitment order lane by lane, with `Reorder::with_panic_limit` to close a
  lane after a run of consecutive inner panics (unlimited by default, each panic costing one
  output).

### Requests between teams

- `Service`, `Calls`, `Reply`, `Requests` (`over`, `call`, `call_blocking`), `ServiceRequests`,
  `ServiceReply`, `Parts::with_service`, `Turn::request`, `AsyncTurn::request`, and
  `RequestError::Undeclared` send requests between teams. Requests are withdrawn on stop or when
  the caller member is given up, count wait time as the service's time, and close the service's
  input once its caller teams finish.

### Supervision, stopping, and inspection

- `Team`, `Snapshot`, `MemberSnapshot`, `LaneSnapshot`, `LiveOptions`, `pooled::LiveOptions`,
  `Shutdown`, `Deadline`, `Grace`, and `ShutdownReport` (`finished`, `detached`, `count` per
  `OutcomeKind`) inspect, tune, and stop a running team gracefully or by abort.
  `Deadline::with_grace` gives calls still running at a graceful stop's deadline a grace period
  before threads detach or tasks cancel.
- Graceful stop hooks: `Work::finish`, `AsyncWork::finish`, `Pipelined::finish`, and
  `AsyncPipelined::finish` run once for each open stream that worked an item (or each pooled member
  that did), emitting tail outputs through `Tail` or `AsyncTail` (`AsyncTail::stopping`) under the
  last worked item with `Parent::is_tail` reading `true`.
- Supervision and caller contract: `DeathCause::Downstream` ends a team through `Phase::Aborting`
  to `Phase::Stopped` when consecutive downstream panics reach the restart limit; `Event::Defect`
  reports internal invariants and lane vocabularies that map one lane to two indexes (returning the
  item and claim to its producer); cancelled task aborts and held downstream-clone drops run on the
  supervisor's task under the crate's documented *Caller code* contract.

### Options, texts, and features

- `TeamOptions` and each team kind's `Options`, with `serde` support for JSON, YAML, and TOML
  (refusing lane documents with `express = null` by name).
- Every public text carrier (`TeamOptions::label`, `Loss::reason`, `CallbackPanic::reason`,
  `BuildFailure`, `RetirementCause`, `ParseLimitError`) uses `packvec`'s `Utf8Bytes`, with
  `TeamOptions::new` accepting any `AsRef<str>` and a minimum Rust version of 1.100 (`packvec`'s
  floor).
- Every public enum is `#[non_exhaustive]` and provides `is_<variant>`, `unwrap_<variant>`, and
  `try_unwrap_<variant>`.
- Feature `tokio`: provides `resident::runtime::TokioRuntime`.
- Feature `tracing`: delivers each team event to the process's `tracing` subscriber before the
  `Observer`, under a `team` span carrying the team's label.
- Feature `replay`: provides `replay::Tape`, `replay::Replay`, and `Parts::with_tape` to record a
  team's supervisor launch and inputs, serialize and deserialize them as a versioned document, and
  replay them through the supervisor.
- Feature `test-util`: provides `test_util` (`Gate`, `Stepper`, `member`, `Script`, `Act`,
  `Scripted`, `BuildAct`, `ScriptedBuild`, `Recorder`, `Recorded`, `Record`, `Settlement`,
  `Passage`), `Parts::with_clock`, and `Parts::with_stepper` for deterministic tests over resident
  threads and tasks.
