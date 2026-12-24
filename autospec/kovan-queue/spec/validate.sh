#!/usr/bin/env bash
# validate.sh <trace.json> ...: is each trace a behaviour of the model of its structure
# (array_*: array_queue.tla, seg_*: seg_queue.tla, disruptor_*: disruptor.tla)? Prints PASS
# with the number of events matched, or FAIL with the largest number of events that can be
# matched and, from one more run, what each thread was at there (QUICK=1: without that run).
# A run that takes the path of a finding may break the invariant its scenario names, and only
# that one; if it does, PASS says so.
# Takes the environment of run.sh; CAP is the time limit of one trace in seconds (600).
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; mkdir -p "$out"
status=0
one() { # trace goal -> the "reached" line of the log, if the goal was reached
  local mod
  case $(basename "$1") in array_*) mod=Trace_array ;; seg_*) mod=Trace_seg ;; disruptor_*) mod=Trace_disruptor ;;
    *) echo "validate.sh: whose trace is $1?" >&2; exit 2 ;; esac
  NAME=trace-$(basename "$1" .json) MODULE=$mod TRACE=$1 GOAL=${2:-} \
    "$here/run.sh" $mod "${WORKERS:-4}" "${CAP:-600}" > /dev/null
  # TLC wraps a long value over several lines: the lines of the "reached" value, joined.
  awk '/^<< ?"reached"/ { p = 1 }
       p && /^(<<"matched"|Model checking|Finished|Progress|The |$)/ { exit }
       p { printf "%s ", $0 }
       END { if (p) print ""; exit !p }' "$out/trace-$(basename "$1" .json).log"
}
for trace in "$@"; do
  name=$(basename "$trace" .json)
  total=$(python3 -c 'import json,sys; print(sum(map(len, json.load(open(sys.argv[1]))["events"].values())))' "$trace")
  log=$out/trace-$name.log
  # A run that broke an invariant stops there: the goal may not have been reached.
  if reached=$(one "$trace") && ! grep -q 'is violated' "$log"; then
    states=$(grep -o '[0-9,]* distinct states found' "$log" | tail -1)
    broke=$(sed -n 's/.*"of", *[0-9]*, *{\([^}]\{1,\}\)}.*/; breaks \1/p' <<< "$reached" | tr -d '"')
    echo "PASS $name: all $total events matched ($states)$broke"
    continue
  fi
  status=1
  most=$(grep -o '^<<"matched", [0-9]*' "$log" | awk '{ if ($2 + 0 > m) m = $2 + 0 } END { print m + 0 }')
  inv=$(grep -m1 -o 'Invariant [A-Za-z_]* is violated' "$log")
  if [ -n "$inv" ]; then
    echo "FAIL $name: ${inv%.}, with $most of $total events matched"; continue
  fi
  # Anything else TLC reports is an error of the run, not a mismatch.
  err=$(grep -m1 '^Error: ' "$log")
  if [ -n "$err" ] || ! grep -q 'Model checking completed' "$log"; then
    echo "ERROR $name: TLC did not run to its end (${err:-see $log})"; continue
  fi
  if [ -n "${QUICK:-}" ]; then echo "FAIL $name: $most of $total events can be matched"; continue; fi
  echo "FAIL $name: $most of $total events can be matched; there:"
  one "$trace" "$most" | cut -c1-2000
done
exit $status
