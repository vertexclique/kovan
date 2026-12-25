#!/usr/bin/env bash
# findings.sh <directory of traces>: what the recorded runs of the real code break. For each
# finding with a property in the model, the run that takes its path: the model accepts the run
# (validate.sh), and the property fails in it (FindingHolds in Trace.tla and Trace_lock.tla).
# Takes the environment of run.sh.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}
status=0
while read -r finding trace module property; do
  NAME=finding-$finding MODULE=$module TRACE=$1/$trace.json FINDING=$finding \
    "$here/run.sh" "$module" "${WORKERS:-4}" 600 > /dev/null
  if grep -q 'Invariant FindingHolds is violated' "$out/finding-$finding.log"; then
    echo "$finding  $trace breaks $property"
  else
    echo "$finding  $trace: $property IS NOT BROKEN: $(grep -m1 -E '^Error|reached' "$out/finding-$finding.log")"; status=1
  fi
done <<'LIST'
D-1 unwind-1 Trace NoOrphanLock
D-2 unwind-1 Trace NoOrphanActive
D-3 late-1 Trace SerialOrder
D-4 pinned-1 Trace HorizonKept
D-5 levels-1 Trace NoOrphanInflight
D-6 locks-1 Trace_lock OneHolder
D-8 aged-1 Trace SnapshotRead
LIST
exit $status
