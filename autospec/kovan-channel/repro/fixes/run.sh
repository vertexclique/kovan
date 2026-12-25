#!/usr/bin/env bash
# run.sh [schedules] [change ...]: the candidate fixes of CH-2 (entry 2 of
# ../../confirmed-bugs.md), each in a private copy of the repository's crates (patch.py, which
# lists them; default: all of them and the code as it is). Runs in each copy the reproductions of
# CH-2, seeds.rs (nine cases, five seeds each, `schedules` a seed, default 100,000) and cost.rs,
# and prints what each gave: ../results/fixes.txt. JOBS: cargo's build jobs (default 4).
set -u
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../.." && pwd)
work=$here/../.fixes-work
export SCHEDULES=${1:-100000}
shift
changes=("$@"); [ $# -gt 0 ] || changes=(none all look ticket swap)
export CARGO_TARGET_DIR=$work/target
bug=test_bug2_rendezvous_send_stays_parked
run_test() { cargo test --release --no-fail-fast -j "${JOBS:-4}" --test "$@" 2>&1 < /dev/null; }
for change in "${changes[@]}"; do
  copy=$work/$change; repro=$copy/autospec/kovan-channel/repro
  rm -rf "$copy"; mkdir -p "$repro"
  # No old modification times: cargo judges by them what to build again.
  tar -C "$repo" --exclude=target -c Cargo.toml kovan kovan-{channel,map,mvcc,stm,queue} | tar -C "$copy" -xm
  tar -C "$here/.." --exclude=target -c Cargo.toml src tests shuttle | tar -C "$repro" -xm
  cp "$here/cost.rs" "$repro/tests/"; cp "$here/seeds.rs" "$repro/shuttle/tests/"
  python3 "$here/patch.py" "$copy/kovan-channel" "$change" || exit 1
  (cd "$repro"; run_test $bug; run_test cost -- --nocapture
   cd shuttle; run_test $bug | sed 's/^test /test shuttle::/') > "$work/$change.log"
done
# One thread each, so side by side.
for change in "${changes[@]}"; do
  (cd "$work/$change/autospec/kovan-channel/repro/shuttle"; run_test seeds -- --nocapture) >> "$work/$change.log" &
done
wait
for change in "${changes[@]}"; do
  echo "== $change"
  grep -E '^test .*(ok|FAILED)$|^error(\[|: could)|^(COST|SEEDS) ' "$work/$change.log"
done
