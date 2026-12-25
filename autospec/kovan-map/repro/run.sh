#!/usr/bin/env bash
# run.sh [runs=20]: every reproduction and control that many times, in release builds, against the
# two crates three directories up. Prints how many runs ended each test which way, and how often
# each failing test's message was printed. A run is given 300 seconds.
set -u
cd "$(dirname "$0")"
runs=${1:-20}
log=$(mktemp -d); trap 'rm -rf "$log"' EXIT
for ((i = 1; i <= runs; i++)); do
  timeout -k 10s 300 cargo test --release -j "${JOBS:-4}" --features variance --no-fail-fast \
    < /dev/null > "$log/$i" 2>&1
done
echo "-- number of runs with each result, of $runs"
grep -h '^test .* \.\.\. ' "$log"/* | sed 's/ - should panic//' | sort | uniq -c
echo "-- messages of the failing tests, with the number of times each was printed"
# The message is what a panic of a test's own thread prints up to the next blank line or note.
awk '/^thread .*panicked at/ { on = 1; next }
     /^note:|^$|^test |^failures:|^----/ { on = 0 }
     on { gsub(/Some\([0-9]+\)|Some\(0x[0-9a-f]+\)/, "Some(..)"); print }' "$log"/* | sort | uniq -c
echo "-- clears until the walk of D-13 yielded the key, one number a run"
grep -hoE 'HopscotchMap: [0-9]+ rounds, found in Some' "$log"/* | grep -oE '[0-9]+' | sort -n | paste -sd' '
