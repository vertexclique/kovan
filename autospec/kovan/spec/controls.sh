#!/usr/bin/env bash
# controls.sh <trace that validates> ...: the negative controls of the trace validation.
# Every trace made here has to be refused; one that validates means a check has no teeth.
#
#   1. Copies of the given traces with one observation changed, one event removed or
#      repeated, or two events swapped (tamper.py): ../traces/first_use-1.json.gz for the
#      first use, ../traces/kept_guard-1.json.gz for the retirement.
#   2. Runs of the instrumented copy of kovan with a seeded defect in the code under test
#      (../harness/instrument.py, DEFECTS), two runs each of the scenario that reaches it. One
#      that leaves no trace is reported (NOT MADE) and fails the script.
#
# Takes the environment of run.sh; needs cargo for the second part.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}
: "${1:?traces that validate, for example ../traces/first_use-1.json.gz ../traces/kept_guard-1.json.gz}"
tampered=$out/tampered defects=$here/../traces/defects status=0
rm -rf "$tampered" "$defects"
for trace in "$@"; do python3 "$here/tamper.py" "$trace" "$tampered"; done
for planted in first_use:no_zero first_use:short_page first_use:id_before_page \
    kept_guard:exit_ends_section kept_by_destructor:exit_drops_kept owed_exit:exit_inside \
    no_id:pin_count_kept no_id:noid_exit_skips id_in_exit:exit_stays_owed; do
  DEFECT=${planted#*:} SCENARIOS=${planted%:*} WORK=$here/../harness/.work-defect "$here/../harness/run.sh" 2 2>&1 | grep '\.json: '
  for n in 1 2; do
    made=${planted#*:}-${planted%:*}-$n
    [ -e "$defects/$made.json.gz" ] || { echo "NOT MADE  $made"; status=1; }
  done
done
rm -rf "$here/../harness/.work-defect"
for t in "$tampered"/*.json "$defects"/*.json.gz; do
  line=$("$here/validate.sh" "$t" | tr '\n' ' ')
  case "$line" in
    FAIL*) echo "refused  ${line#FAIL }" ;;
    *) echo "NOT REFUSED  $(basename "$t"): $line"; status=1 ;;
  esac
done
exit $status
