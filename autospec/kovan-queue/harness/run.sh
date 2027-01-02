#!/usr/bin/env bash
# run.sh [runs]: instrument a private copy of kovan-queue, build the scenarios against it,
# run each scenario `runs` times (default 3), and write one trace a run to ../traces.
# With DEFECT set (see instrument.py) the copy carries a seeded defect and the traces go to
# ../traces/defects: negative controls, which the validation has to refuse.
#
#   SCENARIOS   the scenarios to run (default: all)
#   JOBS        cargo's jobs (default 4)
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$here/../../..
work=${WORK:-$here/.work}
runs=${1:-3}
# seg_small* run with segments of two cells, so that the segments change all the time.
all="array_cap1 array_cap2 array_cap4 array_wrap array_never_full seg_full seg_full_try
     seg_small seg_small_try seg_small_ask seg_small_wrap seg_small_push
     seg_small_pointer seg_small_link seg_small_write
     disruptor_spin disruptor_yield disruptor_block disruptor_size1
     disruptor_multi disruptor_multi_block disruptor_chain disruptor_chain_block
     disruptor_handler_panic disruptor_claim_panic disruptor_late_publish disruptor_give_up
     disruptor_over_answer disruptor_no_gate"
mkdir -p "$work"; rm -rf "$work/kovan-queue" "$work/scenarios" "$work/raw"
python3 "$here/instrument.py" "$repo/kovan-queue" "$work/kovan-queue" ${DEFECT:+"$DEFECT"}
cp -r "$here/scenarios" "$work/scenarios"
# The copy is a workspace of its own, with the package fields of the repository's and kovan
# itself, unchanged, by path.
python3 - "$repo/Cargo.toml" "$work/Cargo.toml" "$repo/kovan" <<'PY'
import os, re, sys
root = open(sys.argv[1]).read()
package = re.search(r"\[workspace\.package\]\n(.*?)(?=\n\[)", root, re.S).group(0)
profile = re.search(r"\[profile\.release\]\n(.*?)(?=\n\[|\Z)", root, re.S).group(0)
open(sys.argv[2], "w").write(
    '[workspace]\nresolver = "2"\nmembers = ["kovan-queue", "scenarios"]\n\n' + package +
    f'\n\n[workspace.dependencies]\nkovan = {{ path = "{os.path.abspath(sys.argv[3])}" }}\n\n' + profile + "\n")
PY
build() { # name: one build of the harness, kept as $work/<name>
  (cd "$work" && cargo build --release -j "${JOBS:-4}" -p kovan-queue-autospec-harness) > "$work/build-$1.log" 2>&1 ||
    { cat "$work/build-$1.log"; exit 1; }
  mv "$work/target/release/kovan-queue-autospec-harness" "$work/$1"
}
build whole
AUTOSPEC_SMALL=1 build small
traces=$here/../traces${DEFECT:+/defects}
mkdir -p "$traces"
for scenario in ${SCENARIOS:-$all}; do
  case $scenario in seg_small*) bin=$work/small ;; *) bin=$work/whole ;; esac
  for n in $(seq 1 "$runs"); do
    raw=$work/raw/$scenario-$n
    rm -rf "$raw"
    timeout -k 10s 120s "$bin" "$scenario" "$raw" "${SEED:-$n}" < /dev/null
    python3 "$here/preprocess.py" "$raw" "$traces/${DEFECT:+$DEFECT-}$scenario-$n.json"
  done
done
