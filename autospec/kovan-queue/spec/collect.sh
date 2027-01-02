#!/usr/bin/env bash
# collect.sh <dir>: after check.sh: what a reader needs of its output, written to <dir>:
# RESULTS.txt (one line a configuration), and for every configuration that found a
# violation its counterexample, one line a step (counterexamples/<configuration>.txt).
# Takes OUT of run.sh. The machine's home directory is replaced by ~ in what is written.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; to=${1:?where to write}
mkdir -p "$to/counterexamples"; rm -f "$to/counterexamples"/*.txt
# In the order of check.sh, whatever the order they were run in.
for name in $(awk '$1 == "run" { print $2 }' "$here/check.sh"); do
  grep "^$name " "$out/RESULTS.txt" || echo "$name NOT RUN"
done > "$to/RESULTS.txt"
for log in $(sed -n 's/^\([A-Z][A-Z]_[a-z0-9_]*\) .*/\1/p' "$out/RESULTS.txt" | sort -u); do
  log=$out/$log.log; name=$(basename "$log" .log)
  found=$(grep -m1 -oE 'Invariant [A-Za-z]+ is violated|Temporal propert(y [A-Za-z]+ was|ies were) violated' "$log") || continue
  { echo "$found"
    python3 "$here/trace_summary.py" "$log"; } > "$to/counterexamples/$name.txt"
done
sed -i "s#$HOME#~#g" "$to/RESULTS.txt" "$to/counterexamples"/*.txt
ls "$to/counterexamples" | wc -l
