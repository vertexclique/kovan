#!/usr/bin/env bash
# run.sh [runs]: the reproduction of entry 6 of ../../confirmed-bugs.md and its control,
# `runs` times each (default 20), against a private copy of kovan with one stop added
# (patch.py). KOVAN names the crate to copy (default: this repository's), so that the same
# tests run against another revision.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$here/../../../..
crate=${KOVAN:-$repo/kovan}
work=$here/../.gated-work
runs=${1:-20}
rm -rf "$work" && mkdir -p "$work"
python3 "$here/patch.py" "$crate" "$work/kovan"
# The copy is a workspace of its own, with the package fields of the crate's workspace.
python3 - "$crate/../Cargo.toml" "$work/Cargo.toml" <<'PY'
import re, sys
root = open(sys.argv[1]).read()
package = re.search(r"\[workspace\.package\]\n(.*?)(?=\n\[)", root, re.S).group(0)
profile = re.search(r"\[profile\.release\]\n(.*?)(?=\n\[|\Z)", root, re.S).group(0)
open(sys.argv[2], "w").write(
    '[workspace]\nresolver = "2"\nmembers = ["kovan"]\n\n' + package + "\n\n" + profile + "\n")
PY
cd "$here"
cargo test --release --no-run 2>&1 | tail -2
for test in test_bug6_claim_panics_with_an_id_free control_claim_with_the_id_untaken; do
  passed=0; failed=0
  for n in $(seq 1 "$runs"); do
    if cargo test --release --test "$test" > "$work/$test-$n.log" 2>&1; then
      passed=$((passed + 1))
    else
      failed=$((failed + 1))
    fi
  done
  echo "$test: passed $passed, failed $failed, of $runs"
  # The lines the runs printed, with how many runs printed each (thread numbers and the
  # path of this checkout taken out).
  grep -h 'panicked at\|exceeded maximum\|was free\|not reached\|did not reach' "$work/$test"-*.log \
    | sed -e 's/^ *//' -e 's/ ([0-9]*) / /' -e "s#$(cd "$here/.." && pwd)/##" | sort | uniq -c || true
done
