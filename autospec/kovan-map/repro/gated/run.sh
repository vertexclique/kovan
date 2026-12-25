#!/usr/bin/env bash
# run.sh [seeds]: D-11 of ../../confirmed-bugs.md under Miri, against a private copy of kovan-map
# with one stop added (patch.py), and against that copy with the claim's order of the revision
# checked put back (the crate has the fix since pull request #54). Each test runs
# under the seeds 0 to seeds-1 (default 100): each is another schedule and other choices among the
# values an atomic load may return. Prints how many seeds failed. Needs a nightly toolchain with Miri.
#
#   TREE   the repository whose kovan and kovan-map are run (default: this one)
#   CPUS   the processors to use, as taskset names them (default 0-3): Miri runs as many seeds at
#          once
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
tree=$(cd "${TREE:-$here/../../../..}" && pwd)
work=$here/../.gated-work
logs=$here/../.gated-logs
mkdir -p "$logs"
seeds=${1:-100}
# kovan does not run without the 16-byte compare-exchange (the repository's .cargo/config.toml).
export RUSTFLAGS="-C target-feature=+cmpxchg16b"
export MIRIFLAGS="-Zmiri-many-seeds=0..$seeds -Zmiri-many-seeds-keep-going -Zmiri-ignore-leaks -Zmiri-tree-borrows -Zmiri-permissive-provenance"
cargo +nightly miri --version
cd "$here"

# copy [release]: the crate under test, a workspace of its own with the repository's package fields.
copy() {
  rm -rf "$work" && mkdir -p "$work"
  python3 "$here/patch.py" "$tree/kovan-map" "$work/kovan-map" "$@"
  python3 - "$tree" "$work/Cargo.toml" <<'PY'
import re, sys
tree, out = sys.argv[1:]
root = open(f"{tree}/Cargo.toml").read()
package = re.search(r"\[workspace\.package\]\n(.*?)(?=\n\[)", root, re.S).group(0)
kovan = re.search(r"^kovan = .*$", root, re.M).group(0).replace('path = "kovan"', f'path = "{tree}/kovan"')
open(out, "w").write(f'[workspace]\nresolver = "2"\nmembers = ["kovan-map"]\n\n{package}\n\n[workspace.dependencies]\n{kovan}\n')
PY
}

# run <test>: under every seed. The seeds print at the same time, so a line may be cut up, a
# seed's number from Miri's own words before it too: those words are counted, not the numbers.
# The output of each run is kept in ../.gated-logs.
run() {
  local log=$logs/$variant.$1.log rc=0 failed started
  taskset -c "${CPUS:-0-3}" timeout -k 10s 3000 cargo +nightly miri test -q --test '*' -- --exact "$1" \
    < /dev/null 2>&1 | sed 's/\x1b\[[0-9;]*m//g' > "$log" || rc=$?
  failed=$({ grep -o 'FAILING SEED:' "$log" || true; } | wc -l)
  started=$({ grep -o 'Trying seed:' "$log" || true; } | wc -l)
  if [ $rc -ge 124 ]; then
    echo "  $1: $failed of $started seeds failed; NOT finished: $seeds asked for, stopped at 3000 s"
  elif [ "$started" -ne "$seeds" ] || { [ $rc -ne 0 ] && [ "$failed" -eq 0 ]; }; then
    echo "  $1: did NOT run, exit code $rc:"
    grep -m3 '^error' "$log" || tail -3 "$log"
  else
    echo "  $1: $failed of $seeds seeds failed"
  fi
  grep -m1 -o 'get answered None for a key .*' "$log" | sed 's/^/    /' || true
}

echo "the crate as it is, with the stop:"
variant=fixed
copy
run a_lookup_finds_a_key_whose_old_slot_a_compute_took
run control_an_insert_that_takes_the_slot_hides_nothing
run control_flags_that_order_the_threads_hide_nothing
echo "with a claim that only releases, as at the revision checked:"
variant=release
copy release
run a_lookup_finds_a_key_whose_old_slot_a_compute_took
