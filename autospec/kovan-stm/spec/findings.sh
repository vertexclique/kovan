#!/usr/bin/env bash
# findings.sh: the recorded runs of the code as it is that take the path of a finding
# (../traces/findings, made by FINDINGS=1 ../harness/run.sh). Two checks each: the run is a
# behaviour of the model from its first event to its last (Trace_finding.cfg), and it breaks
# the invariant the finding is about (Trace.cfg). Takes the environment of run.sh.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}
status=0
while read -r id scenario invariant; do
  for trace in "$here"/../traces/findings/"$scenario"-*.json; do
    name=$(basename "$trace" .json)
    line=$(QUICK=1 CFG=Trace_finding "$here/validate.sh" "$trace" | tr '\n' ' ')
    CFG=Trace "$here/validate.sh" "$trace" > /dev/null
    found=$(grep -o -m1 'Invariant [A-Za-z]* is violated' "$out/trace-$name.log" | awk '{print $2}')
    verdict=as-expected
    case "$line" in PASS*) ;; *) verdict=UNEXPECTED ;; esac
    [ "$found" = "$invariant" ] || verdict=UNEXPECTED
    [ $verdict = as-expected ] || status=1
    echo "$verdict  $id ${line% }; violates ${found:-nothing}, expected $invariant"
  done
done <<'LIST'
STM-1 blocked NoSelfDeadlock
STM-2 panics LockOwned
STM-3 engines AbortHasCause
STM-4 undone NoSelfDoom
LIST
exit $status
