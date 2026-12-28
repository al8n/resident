# Changelog

All notable changes to this crate are documented here. The project follows semantic versioning;
before 1.0, a minor bump (0.x to 0.y) signals a breaking change.

New entries go under `## Unreleased`. A release renames that section to `## X.Y.Z (YYYY-MM-DD)` and
opens a new, empty `## Unreleased` above it. `ci/changelog.sh` checks this structure on every pull
request, and `release.yml` publishes the released section as the GitHub Release notes.

## Unreleased

- `pooled::threads`, `Parts`, `Staffed`, `pooled::Producer`, `Permit`, and `OwnedPermit`: build a
  pooled team of resident OS threads over `fairlane` lanes and send items into it.
- `pooled::tasks`: build a pooled team of async runtime tasks over `AsyncBuild`, `AsyncWork`, and
  `AsyncTurn`.
- `Turn::emit`, `Turn::is_stopping`, and `Turn::is_given_up`: emit outputs during a turn and check
  whether the team is stopping or gave an item up.
- `AsyncTurn::emit`, `AsyncTurn::is_stopping`, `AsyncTurn::is_given_up`, and `AsyncTurn::answer`:
  awaited turn doors that are safe to drop while pending. A door that its body leaves unpolled loses
  its place in line, and blames nobody; a body that hangs beside its door is fenced as stalled.
- `AsyncTurn::stopping`: a body awaits an aborting stop beside its other work.
- `EmitError::GivenUp`: the team gave the item up before this output, or at this output where the
  team took this member's downstream away. An output handed back at a stop, a closed downstream, or
  a closed cell gives its item up at that door, so a later answer for it is refused.
- `Displacement::Undelivered`: an output of the item did not go below as its door made it, and the
  team gave the item up at that door. A panic of the body beside such an item blames nobody.
- `Downstream::settled` tells the item's `Fate`: `Whole`, or `GivenUp` with the name of the outcome
  its claim read. It is told once for an item, after its claim was settled, and after every output
  and every other mark of that item. `Downstream` names the kinds of item that are told none.
- `CallbackKind::PollReady`, `CallbackKind::Send`, and `CallbackKind::Clone`: a panic of a
  downstream's `poll_ready`, `send` or `clone` inside an emit is caught and told to the observer.
  The item is given up, nobody is blamed, and the member's next door goes through a fresh clone.
- `Displacement::GivenUp`: an item's stream was given up by its producer, by its body, or by the
  team. `CallbackKind::StreamDefault`: the `Default` that makes a stream's first state panicked.
- `keyed::Address`, `keyed::Partitioner`, `Placer`, `Pull`, `Members`, `Mobility`, `Movable`, and
  `Pinned`: name an item's key, scope and stream's end, choose who places a new stream, and choose
  whether a stream's state may move between members.
- `keyed::threads`, `keyed::Producer` (`reserve`, `reserve_owned`, `try_reserve`, `release`,
  `give_up`, `open_streams`, `live`), `keyed::LiveOptions`, `Turn::give_up_stream`, and keyed
  stream readings in `Snapshot`: build a keyed team of resident OS threads whose items of one key's
  stream run one at a time in order on one stream state.
- `with_released_scopes` and `released_scopes` on `keyed::Options` and `pipelined::Options`, and
  `DEFAULT_RELEASED_SCOPES`: a team remembers that many released scopes, 1024 by default, and refuses
  an item that comes under one of them, whatever its key.
- `keyed::tasks` and `AsyncTurn::give_up_stream`: build a keyed team of async runtime tasks over
  `AsyncBuild`, `AsyncWork`, and `AsyncTurn`, with `Send` stream states even when pinned, and let a
  task body give up its current stream at the end of a turn.
- `Pipelined`, `pipelined::Turn` and `pipelined::threads`: a keyed team whose body works each item
  in two stages, `prepare` on any free member and `advance` on the stream's owner.
  `Snapshot::preparable` and `Snapshot::prepared` count what waits for each.
- `AsyncPipelined`, `pipelined::AsyncTurn` and `pipelined::tasks`: the same team on runtime tasks,
  for a `prepare` that waits for another party.
- `Downstream::poll_ready` now returns `Poll<Result<(), DownstreamClosed<()>>>` with
  `From<fairlane::Closed> for DownstreamClosed<()>`.
- Every text of a team's is packvec's `Utf8Bytes`: a team's label, `Loss::reason`,
  `CallbackPanic::reason`, `BuildFailure`, `RetirementCause` and `ParseLimitError`.
  `TeamOptions::new` takes any `AsRef<str>` as its label. The minimum Rust is 1.100, packvec's.
- `resident::fairlane` is `fairlane` 0.2, with its feature `parking_lot`. An options document whose
  lane has an `express` of `null` is refused by name.
- `Event::Defect` also tells of a lane vocabulary that names two indexes for one lane: the message
  that met it goes into no lane, and its item and claim come back to its producer.
- `DeathCause::Downstream`: a downstream whose calls panic as many times in a row as the restart
  limit ends the team without passing through `Phase::Dead`.
- `Team`, `Snapshot`, `MemberSnapshot`, `LaneSnapshot`, `Shutdown`, `Deadline`, `Grace`,
  `LiveOptions`, and `pooled::LiveOptions`: inspect snapshots, tune live options, and stop a
  running team gracefully or by abort. `Deadline::with_grace` gives the calls that still run at a
  graceful stop's deadline a time to return in; without it they have none.
- `ShutdownReport::count`: how many of a team's items were settled with each outcome, from its
  launch to its stop.
- `Work::finish` and `AsyncWork::finish` run at a graceful stop: once for each open stream that
  worked an item, or, in a pooled team, for each member that did. `Tail::emit`, `Tail::is_stopping`
  and, awaited, `AsyncTail`'s, with `AsyncTail::stopping`: what a hook sends goes below under the
  last item worked, and `Parent::is_tail` reads `true`. `ShutdownReport::finished` counts the hooks
  that returned.
- `Reply`, `Requests` (`over`, `call`, `call_blocking`), `Parts::with_service`, `Turn::request`,
  `AsyncTurn::request`, and `RequestError::Undeclared`: send requests between teams. A request is
  withdrawn on a stop, or once its member is given up; its wait counts as the service's time; and a
  service sees its end of input when its caller teams finish.
- `ServiceRequests` and `ServiceReply`: a service's `Requests` and `Reply`, named by its `Service`
  alone.
- A cancelled task's `abort`, and the drop of a downstream's clone that rested with a member, run on
  the team's supervisor's task: a clone's drop must not block, as `Downstream` says.
- The crate's documentation states the contract for caller code: what a team guarantees it, which
  panics are caught and told to the observer, and what it must ensure.
- A downstream that answers closed closes the lane of the item it was asked for, and not every
  lane: a member goes on sending in its other lanes. A downstream that is wholly closed is asked
  once for each lane.
- `Reorder` and `Arrival`: a downstream that passes a pooled team's outputs on in the order in
  which their items were committed, lane by lane.
- `Reorder::with_panic_limit`: how many panics of the inner downstream in a row close a lane. By
  default none do, and each panic costs one output.
- `test_util` (behind `test-util`): `Gate`, `Stepper`, `member`, `Script`, `Act`, `Scripted`,
  `BuildAct`, `ScriptedBuild`, `Recorder`, `Recorded`, `Record`, `Settlement`, `Passage`,
  `Parts::with_clock`, and `Parts::with_stepper` for deterministic tests over resident threads and
  tasks.
- `replay::Tape`, `replay::Replay`, and `Parts::with_tape` (behind the `replay` feature): record a
  team's supervisor launch and inputs, serialize and deserialize them as a versioned document, and
  replay them through the supervisor to reproduce its events and a trace of its actions.
- The feature `tracing`: each of a team's events is told to the process's `tracing` subscriber too,
  before the observer hears it, under a span `team` with the team's label.
- Every public enum answers `is_<variant>`, and gives the value inside a variant by
  `unwrap_<variant>` and `try_unwrap_<variant>`.
