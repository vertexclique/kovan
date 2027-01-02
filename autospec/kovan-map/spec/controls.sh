#!/usr/bin/env bash
# controls.sh <model>: the negative controls of a map's trace validation (chained or hopscotch).
# Every trace made here has to be refused; one that validates means a check has no teeth.
#
#   1. Copies of its traces with one observation changed, one event removed or repeated, or two
#      events swapped (tamper.py), from the shortest trace that has the event.
#   2. Runs of the instrumented copy of the crate with a defect planted in the code under test
#      (../harness/hooks_*.py, DEFECTS), two runs each of the scenario that shows it.
#
# Takes the environment of run.sh; needs cargo for the second part (NORUN=1 takes the traces of
# ../traces/defects as they are).
set -u
here=$(cd "$(dirname "$0")" && pwd)
model=${1:?model: chained or hopscotch}
out=${OUT:-$here/out}
tampered=$out/tampered-$model; rm -rf "$tampered"
python3 "$here/tamper.py" "$tampered" $(wc -c "$here/../traces/$model"/*.json | sort -n | awk '$2 != "total" { print $2 }') || exit 1
case $model in
  chained) defects="copy_unfrozen:clone_panic freeze_heads:grow no_count:grow no_check:held no_cleanup:held mark_lost:conditional" prefix=chained ;;
  hopscotch) defects="no_stamp:displace no_second_look:churn give_old_back:grow copy_unheld:grow bit_left:shrink no_met:iterate_moved" prefix=hop ;;
esac
if [ -z "${NORUN:-}" ]; then
  rm -rf "$here/../traces/defects/$model"
  for d in $defects; do
    DEFECT=${prefix}_${d%:*} MAPS=$model SCENARIOS=${d#*:} WORK=$here/../harness/.work-defect "$here/../harness/run.sh" 2 2>&1 |
      grep '\.json: ' | cut -d';' -f1
  done
  rm -rf "$here/../harness/.work-defect"
fi
status=0
for t in "$tampered"/*.json "$here/../traces/defects/$model"/*.json; do
  line=$("$here/validate.sh" "$model" "$t" | tr '\n' ' ')
  case "$line" in
    FAIL*) echo "refused  ${line#FAIL }" ;;
    *) echo "NOT REFUSED  $(basename "$t" .json): $line"; status=1 ;;
  esac
done
exit $status
