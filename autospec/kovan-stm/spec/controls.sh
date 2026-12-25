#!/usr/bin/env bash
# controls.sh <trace that validates> ...: the negative controls of the trace validation.
# Every trace made here has to be refused; one that validates means a check has no teeth.
#
#   1. Copies of each given trace with one observation changed, one event removed or two
#      events swapped (tamper.py).
#   2. Runs of the instrumented copy of kovan-stm with a seeded defect in the code under test
#      (../harness/instrument.py, DEFECTS), RUNS runs (default 2) of a scenario that meets
#      it.
#
# Takes the environment of run.sh; needs cargo for the second part (WORK: where to build).
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}
[ $# -gt 0 ] || { echo "usage: controls.sh <a trace that validates, for example ../traces/skew-1.json> ..." >&2; exit 2; }
tampered=$out/tampered; rm -rf "$tampered"
for trace in "$@"; do python3 "$here/tamper.py" "$trace" "$tampered"; done
rm -f "$here"/../traces/defects/*.json
work=${WORK:-$here/../harness/.work-defect}
while read -r defect scenario; do
  DEFECT=$defect SCENARIOS=$scenario WORK=$work "$here/../harness/run.sh" "${RUNS:-2}" 2>&1 | grep '\.json: ' | cut -d';' -f1
done <<'LIST'
keep_locks overlap
skip_validation skew
no_lock_check transfer
no_read_check skew
no_post_check skew
publish_first transfer
rollback_too transfer
LIST
rm -rf "$here/../harness/.work-defect"
status=0
for t in "$tampered"/*.json "$here"/../traces/defects/*.json; do
  line=$(QUICK=1 "$here/validate.sh" "$t" | tr '\n' ' ')
  case "$line" in
    FAIL*) echo "refused  ${line#FAIL }" ;;
    *) echo "NOT REFUSED  $(basename "$t" .json): $line"; status=1 ;;
  esac
done
exit $status
