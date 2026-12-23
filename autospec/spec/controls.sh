#!/usr/bin/env bash
# controls.sh <a trace that validates>: the negative controls of the trace validation.
# Every trace made here has to be refused; one that validates means a check has no teeth.
#
#   1. Copies of the given trace with one observation changed, one event removed or two
#      events swapped (tamper.py).
#   2. Runs of the instrumented copy of kovan with a seeded defect in the code under test
#      (../harness/instrument.py, DEFECTS), two runs of the first-use scenario each.
#
# Takes the environment of run.sh; needs cargo for the second part.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}
trace=${1:?a trace that validates, for example ../traces/first_use-1.json}
tampered=$out/tampered; rm -rf "$tampered"
python3 "$here/tamper.py" "$trace" "$tampered"
for defect in no_zero short_page id_before_page; do
  DEFECT=$defect SCENARIOS=first_use WORK=$here/../harness/.work-defect "$here/../harness/run.sh" 2 2>&1 | grep '\.json: '
done
rm -rf "$here/../harness/.work-defect"
status=0
for t in "$tampered"/*.json "$here"/../traces/defects/*.json; do
  line=$("$here/validate.sh" "$t" | tr '\n' ' ')
  case "$line" in
    FAIL*) echo "refused  ${line#FAIL }" ;;
    *) echo "NOT REFUSED  $(basename "$t" .json): $line"; status=1 ;;
  esac
done
exit $status
