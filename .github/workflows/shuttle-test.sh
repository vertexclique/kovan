#!/usr/bin/env bash
# Run every shuttle-model-checked test target in the workspace.
#
# Test targets are DISCOVERED, never hand-listed: any test target whose name
# starts with `shuttle_` is picked up automatically, in any crate. Adding
# `<crate>/tests/shuttle_foo.rs` is enough -- this script and the CI workflow
# need no edit.
#
# Each run turns on the crate's own `shuttle` feature (see `kovan`'s doc
# comment on that feature: it swaps `Atomic<T>` for shuttle's instrumented
# equivalent, cascading through the crates built on it). A crate with a
# shuttle_* target but no such feature fails the run: cargo refuses a feature
# the package does not declare.
#
# Release mode throughout: shuttle's own scheduling overhead dwarfs the
# workload either way, and release keeps the per-iteration cost (so the
# total run) down.
set -euo pipefail

command -v jq >/dev/null || { echo "jq is required" >&2; exit 1; }

# package<TAB>testtarget for every registered shuttle_* test target
MAP="$(cargo metadata --format-version 1 --no-deps \
  | jq -r '.packages[] as $p | $p.targets[]
           | select(.kind | index("test"))
           | select(.name | startswith("shuttle_"))
           | "\($p.name)\t\(.name)"' \
  | sort)"

if [ -z "$MAP" ]; then
  echo "No shuttle_* test targets discovered. Refusing to report success." >&2
  exit 1
fi

echo "Discovered shuttle test targets:"
echo "$MAP" | sed 's/^/  /'
echo

# One process a test. A shuttle build with `recycle` keeps what every execution
# leaves in its depots (`DEPOTS` in kovan/src/recycle.rs), tens of kilobytes an
# execution, so a process holds the sum over the tests it runs: kovan-channel's
# target in one process passed 20 GB, more than a CI runner has. A test alone
# stays under 5 GB.
FAILED=0
while IFS=$'\t' read -r p t; do
  echo "==> $p --test $t"
  run=(cargo test -p "$p" --features "shuttle${SHUTTLE_FEATURES:+,$SHUTTLE_FEATURES}" --release --test "$t")
  names="$("${run[@]}" -- --list --format terse < /dev/null | sed -n 's/: test$//p')" || { FAILED=1; continue; }
  # A target whose tests need a feature this run lacks lists none.
  [ -n "$names" ] || { echo "no test with these features"; continue; }
  while IFS= read -r name; do
    "${run[@]}" -- --exact "$name" < /dev/null || FAILED=1
  done <<< "$names"
done <<< "$MAP"

exit "$FAILED"
