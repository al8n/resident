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
