#!/bin/bash
set -euo pipefail

# Miri under Tree Borrows, on one target.
#
# This script and `ci/miri_sb.sh` are deliberate near-duplicates: they differ in `MIRIFLAGS` and in
# nothing else, and are two files so that each workflow runs exactly one aliasing model.
#
# Usage: [SHARD=K/N] ci/miri_tb.sh <TARGET>
#
# Without `SHARD`, runs the whole suite. With `SHARD=K/N`, takes unit tests K, K + N,
# K + 2N and so on from libtest's sorted listing for each pass, and runs the integration tests and
# doctests on shard 1 alone.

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

if [ -z "${1:-}" ]; then
  echo "::error::TARGET is not provided" >&2
  exit 1
fi

TARGET="$1"

# A C compiler for the target. `cargo miri test` builds dev-dependencies and their build scripts
# for TARGET, which can compile C on cross targets. Miri itself links nothing.
if [ "$(uname)" = "Linux" ]; then
  packages=""
  case "$TARGET" in
    aarch64-unknown-linux-gnu) packages="gcc-aarch64-linux-gnu" ;;
    i686-unknown-linux-gnu) packages="gcc-multilib" ;;
    powerpc64-unknown-linux-gnu) packages="gcc-powerpc64-linux-gnu" ;;
    s390x-unknown-linux-gnu) packages="gcc-s390x-linux-gnu" ;;
    riscv64gc-unknown-linux-gnu) packages="gcc-riscv64-linux-gnu" ;;
  esac
  if [ -n "$packages" ]; then
    sudo apt-get update
    sudo apt-get install -y --no-install-recommends "$packages"
  fi
fi

rustup toolchain install nightly --profile minimal --component miri --component rust-src
rustup override set nightly
cargo miri setup

export MIRIFLAGS="-Zmiri-strict-provenance -Zmiri-disable-isolation -Zmiri-symbolic-alignment-check -Zmiri-tree-borrows"

log_file=""
trap '[ -z "$log_file" ] || rm -f "$log_file"' EXIT

run_pass() {
  local pass="$1"
  if [ -z "${SHARD+set}" ]; then
    cargo miri test --target "$TARGET" "$pass"
    return
  fi

  local raw_list
  raw_list=$(cargo miri test --target "$TARGET" "$pass" --lib -- --list --format terse)

  local all_tests=()
  local line
  while IFS= read -r line; do
    if [[ "$line" == *": test" ]]; then
      all_tests+=("${line%: test}")
    fi
  done <<<"$raw_list"

  local total=${#all_tests[@]}
  if [ "$total" -eq 0 ]; then
    echo "::error::$pass: test list is empty"
    exit 1
  fi

  local slice=()
  local i
  for ((i = shard; i < total; i += shards)); do
    slice+=("${all_tests[i]}")
  done

  local count=${#slice[@]}
  if [ "$count" -eq 0 ]; then
    echo "::error::$pass: shard $SHARD holds no test ($total listed)"
    exit 1
  fi

  if [ -z "$log_file" ]; then
    log_file=$(mktemp)
  fi
  : >"$log_file"

  cargo miri test --target "$TARGET" "$pass" --lib -- --exact "${slice[@]}" | tee "$log_file"

  local ran
  ran=$(awk '/^running [0-9]+ tests?$/ { n = $2; found++ } END { if (found == 1) print n }' "$log_file")
  if [ -z "$ran" ] || [ "$ran" -ne "$count" ]; then
    echo "::error::$pass: shard $SHARD expected $count tests, libtest reported ${ran:-none}"
    exit 1
  fi
  echo "shard $SHARD ($pass): ran $ran of $total unit tests"

  if [ "$shard" -eq 0 ]; then
    cargo miri test --target "$TARGET" "$pass" --test '*'
    cargo miri test --target "$TARGET" "$pass" --doc
  fi
}

# Two passes, the two ends of the feature range: everything on, then no optional features. The
# crate is std-only and forbids `unsafe`; the second pass exercises the default build without
# optional feature code.
#
# No `--all-targets`: the default selection runs the unit tests, the integration tests and the
# doctests; when sharded, `--lib`, `--test '*'` and `--doc` cover those three between them.
run_pass --all-features
run_pass --no-default-features
