# Changelog

All notable changes to this crate are documented here. The project follows semantic versioning;
before 1.0, a minor bump (0.x to 0.y) signals a breaking change.

New entries go under `## Unreleased`. A release renames that section to `## X.Y.Z (YYYY-MM-DD)` and
opens a new, empty `## Unreleased` above it. `ci/changelog.sh` checks this structure on every pull
request, and `release.yml` publishes the released section as the GitHub Release notes.

## Unreleased

- `Downstream::settled` takes a second parameter, the item's `Fate`: `Whole`, or `GivenUp` with
  the name of the outcome its claim read. It is told once for an item, after its claim was settled,
  and after every output and every other mark of that item.
- `CallbackKind` names three more of a downstream's calls: `PollReady`, `Send` and `Clone`.
- `Displacement::Undelivered`: an output of the item did not go below as its door made it, and the
  team gave the item up at that door.
- `EmitError::GivenUp`: the team gave the item up before this output, or at this output where the
  team took this member's downstream away.
- A panic of a downstream's `poll_ready`, `send` or `clone` inside an emit is caught and told to
  the observer: the item is given up with `Displacement::Undelivered`, nobody is blamed, the clone
  is let go, and the member's next door goes through a fresh one.
- An output handed back by an emit at a stop, a closed downstream, or a closed cell gives its item
  up at that door, so a later answer for it is refused.
- `pooled::threads`, `Parts`, `Staffed`, `pooled::Producer`, `Permit`, and `OwnedPermit`: build a
  pooled team of resident OS threads over `fairlane` lanes and send items into it.
- `pooled::tasks`: build a pooled team of async runtime tasks over `AsyncBuild`, `AsyncWork`, and
  `AsyncTurn`.
- `Turn::emit`, `Turn::is_stopping`, and `Turn::is_given_up`: emit outputs during a turn and check
  whether the team is stopping or gave an item up.
- `AsyncTurn::emit`, `AsyncTurn::is_stopping`, `AsyncTurn::is_given_up`, and `AsyncTurn::answer`:
  awaited turn doors that are safe to drop while pending, cleaning up any parked downstream wait
  before the body's next poll.
- `Team`, `Snapshot`, `MemberSnapshot`, `LaneSnapshot`, `Shutdown`, `Deadline`, `Grace`,
  `LiveOptions`, and `pooled::LiveOptions`: inspect snapshots, tune live options, and stop a
  running team gracefully or by abort.
- `DeathCause::Downstream`: a downstream whose calls panic as many times in a row as the restart
  limit ends the team without passing through `Phase::Dead`.
- Removed the unused `tracing` feature and optional dependency until tracing instrumentation is
  added.
