#!/usr/bin/env bash
# controls.sh [trace.json ...]: the negative controls of the trace validation. Every trace
# made here has to be refused; one that validates means a check has no teeth.
#
#   1. Copies of traces that validate (default: thirteen of ../traces, of all three
#      structures) with one observation changed, one event removed, doubled or moved, or two
#      events swapped; and runs of the findings that no longer name what they break (tamper.py).
#   2. Runs of the instrumented copy of kovan-queue with a seeded defect in the code under
#      test (../harness/instrument.py, DEFECTS), two runs of one scenario each.
#
# Takes the environment of run.sh; needs cargo for the second part. JOBS: how many traces are
# checked at a time (default 1).
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}
traces=$here/../traces
[ $# -gt 0 ] || set -- "$traces"/{array_cap2,seg_small,seg_small_link,disruptor_multi,disruptor_block}-1.json \
  "$traces"/{array_never_full,disruptor_multi_block,disruptor_chain_block,disruptor_claim_panic}-1.json \
  "$traces"/{disruptor_late_publish,disruptor_give_up,disruptor_over_answer,disruptor_no_gate}-1.json
tampered=$out/tampered; rm -rf "$tampered" "$traces/defects"
python3 "$here/tamper.py" "$tampered" "$@"
missing=0
while read -r defect scenario; do
  DEFECT=$defect SCENARIOS=$scenario WORK=$here/../harness/.work-defect "$here/../harness/run.sh" 2 |
    grep '\.json: ' || { echo "NOT RECORDED  $defect"; missing=1; }
done <<'LIST'
array_lap array_cap2
array_free_first array_cap1
seg_word_zero seg_small
seg_no_swap seg_small_write
seg_no_tail_help seg_small_pointer
disruptor_gate_late disruptor_yield
disruptor_seq_first disruptor_yield
disruptor_unchecked disruptor_multi
LIST
rm -rf "$here/../harness/.work-defect"
one() {
  line=$("$here/validate.sh" "$1" | tr -s '\n ' ' ')
  case "$line" in
    FAIL*) echo "refused  ${line#FAIL }" ;;
    *) echo "NOT REFUSED  $(basename "$1" .json): $line" ;;
  esac
}
export -f one; export here
results=$(printf '%s\n' "$tampered"/*.json "$traces"/defects/*.json | xargs -P "${JOBS:-1}" -I{} bash -c 'one {}' | sort)
echo "$results"
[ $missing = 0 ] && ! grep -q '^NOT' <<< "$results"
