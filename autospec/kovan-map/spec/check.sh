#!/usr/bin/env bash
# check.sh [workers [model ...]]: every configuration of both models (chained, hopscotch) under
# TLC, one after the other, and one line a configuration in $OUT/RESULTS.txt: what TLC found, what
# the configuration is expected to find, and how much it searched. Takes the environment of run.sh.
# ONLY is a pattern of configuration names to run (default MC*).
#
# What a configuration is expected to find is in the comment at its head: "Expected: X violated"
# (a known defect of ../defect-ledger.json, or one planted in the model), else nothing. A search
# stopped by its time limit ($CAP, default 600 s) is reported as not finished, never as a pass. The
# configurations MC_sim* are random walks, which only the time limit ends ($WALK, default 240 s).
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; mkdir -p "$out"
workers=${1:-8}; [ $# -gt 0 ] && shift
results=$out/RESULTS.txt; : > "$results"
run() { # model configuration seconds expected [more TLC arguments]
  local model=$1 name=$2 cap=$3 expect=$4; shift 4
  local t0=$SECONDS log=$out/$model-$name.log states outcome verdict
  "$here/run.sh" "$model" "$name" "$workers" "$cap" "$@" > /dev/null
  outcome=$(sed -nE 's/^Error: (Invariant|Action property|Temporal property) ([A-Za-z]+) (is|was) violated.*/violated \2/p' "$log" | head -1)
  states=$(grep -o '[0-9,]* distinct states found' "$log" | tail -1)
  [ -z "$states" ] && states=$(grep -o 'Progress: [0-9,]* states checked, [0-9,]* traces generated' "$log" | tail -1)
  if [ -n "$outcome" ]; then :
  elif grep -q '^Error: ' "$log"; then outcome="TLC error: $(grep -m1 '^Error: ' "$log" | cut -c1-120)"
  elif grep -q 'Model checking completed. No error has been found' "$log"; then outcome="no violation, search complete"
  else outcome="no violation found, search NOT finished (stopped at ${cap}s)"; fi
  case "$expect:$outcome" in
    "none:no violation, search complete" | "walks:no violation found"*) verdict=as-expected ;;
    "none:no violation found"*) verdict=unfinished ;;
    *) if [ "$outcome" = "violated $expect" ]; then verdict=as-expected; else verdict=UNEXPECTED; fi ;;
  esac
  printf '%-10s %-34s %-12s %s; expected %s; %s; %ss\n' "$model" "$name" "$verdict" "$outcome" "$expect" \
    "${states:-no count}" "$((SECONDS - t0))" | tee -a "$results"
}
[ $# -eq 0 ] && set -- chained hopscotch
for model in "$@"; do
  for cfg in "$here/$model"/${ONLY:-MC*}.cfg; do
    name=$(basename "$cfg" .cfg)
    head=$(sed -n 's/^\\\* //p' "$cfg" | tr '\n' ' ')
    expect=$(grep -oE 'Expected: [A-Za-z]+ violated' <<< "$head" | awk '{ print $2 }')
    case $name in
      MC_sim*) run "$model" "$name" "${WALK:-240}" walks -simulate -depth "${DEPTH:-600}" ;;
      *) run "$model" "$name" "${CAP:-600}" "${expect:-none}" ;;
    esac
  done
done
