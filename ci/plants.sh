#!/bin/bash
#
# Runs each plant of `ci/plants`: one deliberate defect, applied alone, and the one law it must
# turn red.
#
#   ci/plants.sh [MANIFEST]             MANIFEST defaults to ci/plants/manifest
#   SHARD=3/12 ci/plants.sh [MANIFEST]  the third of twelve shards of it alone
#
# A shard `K/N` takes the plant lines K, K + N, K + 2N and so on, in the manifest's order, where
# blank lines and comments are not counted. So the shards 1/N to N/N run every plant once between
# them, and each takes an even part of every runner's lines, which stay together. A malformed
# `SHARD`, an empty one, and a shard that holds no plant are errors.
#
# Each line of the manifest names a patch of `ci/plants`, and the full path of one unit test. For
# each line the patch is applied to a clean tree, that one test is run with every feature on, and
# the patch is taken back out. The line passes only where libtest printed `test <path> ... FAILED`
# (or, for a `loom` model, where cargo exited non-zero and either loom panicked with a deadlock
# inside that named test, or that named test panicked under `src/models/` and a destructor during
# unwinding then aborted the process with `thread caused non-unwinding panic. aborting.`). A law
# that never ran was not seen red. A patch that no longer applies, or that does not compile, fails
# its line, and any failed line fails the run. Blank lines and lines that start with `#` are
# skipped.
#
# A third word names a runner: `stress` runs the named test in the `stress` integration test binary
# (`--release --all-features --test stress -- --include-ignored --test-threads=1`); `strict` runs
# the named test in the `strict` integration test binary (`--release --all-features --test strict
# -- --include-ignored --test-threads=1`); `loom` runs a loom model in its place (built with
# `--cfg loom`, the `loom` feature and `--release`, under a preemption bound of 3). Any other third
# word, and any fourth, fails its line by name. The `stress` lines come before the `strict` lines,
# and the `loom` lines come last in the manifest: a change of `RUSTFLAGS` builds everything again.
#
# No warning is denied here: a plant may leave a name unused, and that must not keep its law from
# running.
#
# Each hunk of a patch must name one place. `git apply` puts a hunk where its old text, its context
# and the lines it removes, stands nearest its line numbers; where that text stands twice in the
# file, a change above it can move the hunk to the other place, and the plant then lands in code its
# law never reads. So before a patch is applied, every hunk's old text must stand exactly once in
# its file at the head, or its line fails: "ambiguous hunk" or "hunk not found".

set -uo pipefail

# Prints each hunk of the patch `$1` whose old text does not stand exactly once in its file at the
# head, and fails where there is one.
hunks_name_one_place() {
  awk '
    function load(path,    line, count) {
      count = 0
      while ((getline line < path) > 0) {
        count++
        text[path, count] = line
      }
      close(path)
      size[path] = count
      loaded[path] = 1
    }
    function check(    i, k, places, same) {
      if (taken == 0 || target == "") {
        taken = 0
        return
      }
      if (!(target in loaded)) {
        load(target)
      }
      places = 0
      for (i = 1; i + taken - 1 <= size[target]; i++) {
        same = 1
        for (k = 1; k <= taken; k++) {
          if (text[target, i + k - 1] != old[k]) {
            same = 0
            break
          }
        }
        if (same) {
          places++
        }
      }
      if (places == 0) {
        print "hunk not found: " target ", " hunk
        bad = 1
      } else if (places > 1) {
        print "ambiguous hunk: " target ", " hunk ", whose old text stands at " places " places"
        bad = 1
      }
      taken = 0
    }
    /^diff --git / { check(); target = ""; inhunk = 0; next }
    /^@@/ { check(); hunk = $0; inhunk = 1; next }
    !inhunk && /^\+\+\+ / { target = substr($0, 5); sub(/^b\//, "", target); next }
    !inhunk { next }
    /^[ -]/ { old[++taken] = substr($0, 2); next }
    /^$/ { old[++taken] = ""; next }
    END { check(); exit bad }
  ' "$1"
}

manifest=${1:-ci/plants/manifest}
if [ ! -s "$manifest" ]; then
  echo "::error::$manifest is missing or empty"
  exit 1
fi
if ! git diff --quiet; then
  echo "::error::the tree has changes of its own: each plant must be applied to a clean one"
  exit 1
fi

shard=0
shards=1
if [ -n "${SHARD+set}" ]; then
  if ! [[ "$SHARD" =~ ^([1-9][0-9]{0,8})/([1-9][0-9]{0,8})$ ]] \
    || [ "${BASH_REMATCH[1]}" -gt "${BASH_REMATCH[2]}" ]; then
    echo "::error::SHARD is \`$SHARD\`: it must be \`K/N\`, with K from 1 to N"
    exit 1
  fi
  shard=$((BASH_REMATCH[1] - 1))
  shards=${BASH_REMATCH[2]}
fi

lines=0
taken=0
failed=0
while read -r patch test runner rest || [ -n "${patch:-}" ]; do
  case "$patch" in
    '' | '#'*) continue ;;
  esac
  lines=$((lines + 1))
  if [ $(((lines - 1) % shards)) -ne "$shard" ]; then
    continue
  fi
  taken=$((taken + 1))
  if [ -z "${test:-}" ] || [ -n "${rest:-}" ]; then
    echo "::error::$manifest: \`$patch\` must be followed by one test path, and at most a runner"
    failed=1
    continue
  fi
  case "${runner:-}" in
    '' | stress | strict | loom) ;;
    *)
      echo "::error::$manifest: \`$patch\`: \`$runner\` is no runner; the third word is \`stress\`, \`strict\`, \`loom\`, or none"
      failed=1
      continue
      ;;
  esac
  file="ci/plants/$patch"
  echo "::group::$patch: $test"
  if ! places=$(hunks_name_one_place "$file"); then
    while IFS= read -r place; do
      echo "::error::$patch: $place"
    done <<<"$places"
    failed=1
    echo "::endgroup::"
    continue
  fi
  if ! git apply --check "$file"; then
    echo "::error::$patch no longer applies"
    failed=1
    echo "::endgroup::"
    continue
  fi
  git apply "$file"
  if [ "${runner:-}" = loom ]; then
    output=$(RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 cargo test --lib --release --features loom -- "$test" --exact --color never < /dev/null 2>&1)
  elif [ "${runner:-}" = stress ]; then
    output=$(cargo test --release --all-features --test stress -- --include-ignored --test-threads=1 "$test" --exact --color never < /dev/null 2>&1)
  elif [ "${runner:-}" = strict ]; then
    output=$(cargo test --release --all-features --test strict -- --include-ignored --test-threads=1 "$test" --exact --color never < /dev/null 2>&1)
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
  elif [ "${runner:-}" = loom ] \
    && [ "$status" -ne 0 ] \
    && grep -qF "thread '$test' " <<<"$output" \
    && grep -qF "deadlock; threads = " <<<"$output"; then
    echo "$patch: \`$test\` was seen red (loom deadlock)"
  elif [ "${runner:-}" = loom ] \
    && [ "$status" -ne 0 ] \
    && awk -v prefix="thread '$test' " '
      index($0, prefix) == 1 && substr($0, length(prefix) + 1) ~ /^(\([0-9]+\) )?panicked at src\/models\// { found = 1 }
      END { exit !found }
    ' <<<"$output" \
    && grep -qF "thread caused non-unwinding panic. aborting." <<<"$output"; then
    echo "$patch: \`$test\` was seen red (loom abort after model panic)"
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
if [ "$taken" -eq 0 ]; then
  echo "::error::shard $SHARD holds no plant: $manifest names $lines"
  exit 1
fi
if [ "$failed" -ne 0 ]; then
  if [ -n "${SHARD+set}" ]; then
    echo "shard $SHARD failed: it ran $taken plants of $lines"
  fi
  exit 1
fi
if [ -n "${SHARD+set}" ]; then
  echo "every plant of shard $SHARD turned its law red: it ran $taken plants of $lines"
else
  echo "every plant turned its law red: $lines of $lines"
fi
