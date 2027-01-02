#!/usr/bin/env bash
# controls.sh <directory of traces that validate>: the negative controls of the trace validation.
# Every trace made here has to be refused; one that validates means a check has no teeth.
#
#   1. Copies of one validated trace a scenario with one observation changed, one event removed or
#      two events swapped (tamper.py).
#   2. Runs of the instrumented copy of kovan-mvcc with a defect planted in the code under test
#      (../harness/instrument.py, DEFECTS), each in the scenario that reaches it.
#
# Takes the environment of run.sh; needs cargo for the second part.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}
traces=${1:?a directory of traces that validate, for example ../traces}
tampered=$out/tampered; rm -rf "$tampered"
python3 "$here/tamper.py" "$traces" "$tampered" || exit 1
if [ -z "${NO_BUILD:-}" ]; then
  rm -rf "$here/../traces/defects"
  while read -r defect scenario; do
    DEFECT=$defect SCENARIOS=$scenario "$here/../harness/run.sh" 2 2>&1 | grep -E '\.json: |rror'
  done <<'LIST'
ts_repeats transfer
late_register transfer
read_past_lock transfer
blind_prewrite transfer
secondaries_first transfer
no_mutex queued
rollback_keeps_data queued
cuts_one_more collect
cap_answers_now external
split_claim locks
LIST
fi
status=0
for t in "$tampered"/*.json "$here"/../traces/defects/*.json; do
  line=$("$here/validate.sh" "$t" | tr '\n' ' ')
  case "$line" in
    FAIL*) echo "refused  ${line#FAIL }" | cut -c1-260 ;;
    *) echo "NOT REFUSED  $(basename "$t" .json): $line"; status=1 ;;
  esac
done
exit $status
