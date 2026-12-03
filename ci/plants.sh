#!/bin/bash
#
# Runs each plant of `ci/plants`: one deliberate defect, applied alone, and the one law it must
# turn red.
#
#   ci/plants.sh [MANIFEST]   MANIFEST defaults to ci/plants/manifest
#
# Each line of the manifest names a patch of `ci/plants`, and the full path of one unit test. For
# each line the patch is applied to a clean tree, that one test is run with every feature on, and
# the patch is taken back out. The line passes only where libtest printed `test <path> ... FAILED`:
# a law that never ran was not seen red. A patch that no longer applies, or that does not compile,
# fails its line, and any failed line fails the run. Blank lines and lines that start with `#` are
# skipped.
#
# A third word, `loom`, runs a loom model in its place: the test is built with `--cfg loom`, the
# `loom` feature and `--release`, under a preemption bound of 3. Any other third word, and any
# fourth, fails its line by name. The `loom` lines come last in the manifest: a change of
# `RUSTFLAGS` builds everything again.
#
# No warning is denied here: a plant may leave a name unused, and that must not keep its law from
# running.

set -uo pipefail

manifest=${1:-ci/plants/manifest}
if [ ! -s "$manifest" ]; then
  echo "::error::$manifest is missing or empty"
  exit 1
fi
if ! git diff --quiet; then
  echo "::error::the tree has changes of its own: each plant must be applied to a clean one"
  exit 1
fi

lines=0
failed=0
while read -r patch test runner rest || [ -n "${patch:-}" ]; do
  case "$patch" in
    '' | '#'*) continue ;;
  esac
  lines=$((lines + 1))
  if [ -z "${test:-}" ] || [ -n "${rest:-}" ]; then
    echo "::error::$manifest: \`$patch\` must be followed by one test path, and at most a runner"
    failed=1
    continue
  fi
  case "${runner:-}" in
    '' | loom) ;;
    *)
      echo "::error::$manifest: \`$patch\`: \`$runner\` is no runner; the third word is \`loom\`, or none"
      failed=1
      continue
      ;;
  esac
  file="ci/plants/$patch"
  echo "::group::$patch: $test"
  if ! git apply --check "$file"; then
    echo "::error::$patch no longer applies"
    failed=1
    echo "::endgroup::"
    continue
  fi
  git apply "$file"
  if [ "${runner:-}" = loom ]; then
    output=$(RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 cargo test --lib --release --features loom -- "$test" --exact --color never < /dev/null 2>&1)
  else
    output=$(cargo test --lib --all-features -- "$test" --exact --color never < /dev/null 2>&1)
  fi
  status=$?
  printf '%s\n' "$output"
  if ! git apply -R "$file"; then
    echo "::error::$patch could not be taken back out"
    exit 1
  fi
  if grep -qxF "test $test ... FAILED" <<<"$output"; then
    echo "$patch: \`$test\` was seen red"
  else
    echo "::error::$patch: libtest did not print \`test $test ... FAILED\` (cargo exited $status)"
    failed=1
  fi
  echo "::endgroup::"
done < "$manifest"

if [ "$lines" -eq 0 ]; then
  echo "::error::$manifest names no plant"
  exit 1
fi
if [ "$failed" -ne 0 ]; then
  exit 1
fi
echo "every plant turned its law red: $lines of $lines"
