#!/usr/bin/env bash
# validate.sh <trace.json[.gz]> ...: is each trace a behaviour of base.tla? Prints PASS with the
# number of events matched, or FAIL with the largest number of events that can be matched
# and, from one more run, what each thread was at there (QUICK=1: without that run). With
# more than one trace it also names the events that none of them has. Compressed traces are
# unpacked into a temporary directory first.
# Takes the environment of run.sh.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; mkdir -p "$out"
status=0
unpacked=$(mktemp -d) || exit 1
trap 'rm -rf "$unpacked"' EXIT
traces=()
for trace in "$@"; do
  if [[ $trace == *.gz ]]; then
    plain=$unpacked/$(basename "$trace" .gz)
    gzip -dc "$trace" > "$plain" || { echo "ERROR $trace: not unpacked"; exit 1; }
    trace=$plain
  fi
  traces+=("$trace")
done
set -- "${traces[@]}"
one() { # trace goal -> the "reached" line of the log, if the goal was reached
  NAME=trace-$(basename "$1" .json) MODULE=Trace TRACE=$1 GOAL=${2:-} \
    "$here/run.sh" Trace "${WORKERS:-4}" "${CAP:-1800}" > /dev/null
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
  if one "$trace" > /dev/null; then
    states=$(grep -o '[0-9,]* distinct states found' "$log" | tail -1)
    echo "PASS $name: all $total events matched ($states)"
    continue
  fi
  status=1
  # Anything TLC reports other than the goal reached is an error of the run, not a mismatch.
  err=$(grep -m1 '^Error: ' "$log")
  if [ -n "$err" ] || ! grep -q 'Model checking completed' "$log"; then
    echo "ERROR $name: TLC did not run to its end (${err:-see $log})"; continue
  fi
  # The largest number of events any order could match (Deepest in Trace.tla).
  most=$(grep -o '^<<"matched", [0-9]*' "$log" | awk '{ if ($2 + 0 > m) m = $2 + 0 } END { print m + 0 }')
  if [ "$most" = "$total" ]; then
    echo "FAIL $name: all $total events can be matched, and then a thread has a step left that the code never made"; continue
  fi
  if [ -n "${QUICK:-}" ]; then echo "FAIL $name: $most of $total events can be matched"; continue; fi
  echo "FAIL $name: $most of $total events can be matched; there:"
  one "$trace" "$most" | cut -c1-2000
done
# The events Trace.tla has a step for that no trace given has: steps no recorded run checks.
[ $# -lt 2 ] || python3 - "$here/Trace.tla" "$@" <<'PY'
import json, re, sys
steps = set(re.findall(r'e\.event = "(\w+)"', open(sys.argv[1]).read()))
seen = {e["event"] for t in sys.argv[2:] for es in json.load(open(t))["events"].values() for e in es}
print("events in none of these traces:", ", ".join(sorted(steps - seen)) or "none")
PY
exit $status
