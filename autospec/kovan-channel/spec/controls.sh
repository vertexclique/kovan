#!/usr/bin/env bash
# controls.sh: the negative controls of the trace validation. Every trace made here has to be
# refused; one that validates means a check has no teeth.
#
#   1. Copies of traces that validate, with one observation changed, one event removed or two
#      events swapped (tamper.py).
#   2. Runs of the instrumented copy of the crate with a planted defect in the code under
#      test (../harness/instrument.py, DEFECTS), two runs of the scenario that shows it.
#
# Takes the environment of run.sh; needs cargo for the second part.
set -u
here=$(cd "$(dirname "$0")" && pwd)
harness=$here/../harness
out=${OUT:-$here/out}
tampered=$out/tampered; rm -rf "$tampered"
python3 "$here/tamper.py" "$here/../traces" "$tampered" || exit 1
rm -rf "$here/../traces/defects"
export CARGO_TARGET_DIR=$harness/.work-defect-target WORK=$harness/.work-defect
while read -r defect scenario; do
  DEFECT=$defect SCENARIOS=$scenario "$harness/run.sh" 2 < /dev/null 2>&1 | grep -E '\.json: |^error|timed out' ||
    echo "NO TRACE of $defect"
done < <(python3 "$harness/instrument.py" --defects)
rm -rf "$harness/.work-defect" "$harness/.work-defect-target"
status=0
for t in "$tampered"/*.json "$here"/../traces/defects/*.json; do
  line=$("$here/validate.sh" "$t" | tr '\n' ' ')
  case "$line" in
    FAIL*) echo "refused  ${line#FAIL }" ;;
    *) echo "NOT REFUSED  $(basename "$t" .json): $line"; status=1 ;;
  esac
done
exit $status
