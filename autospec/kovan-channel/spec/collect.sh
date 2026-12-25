#!/usr/bin/env bash
# collect.sh <dir>: after check.sh: what a reader needs of its output, written to <dir>:
# RESULTS.txt (one line a configuration), and for every configuration that found a violation
# its counterexample, one line a step (counterexamples/<configuration>.txt). Takes OUT of
# run.sh. The machine's home directory is replaced by ~ in what is written.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; to=${1:?where to write}
mkdir -p "$to/counterexamples"; rm -f "$to/counterexamples"/*.txt
: > "$to/RESULTS.txt"
while read -r name _; do
  [[ -z $name || $name == \#* ]] && continue
  grep "^$name " "$out/RESULTS.txt" >> "$to/RESULTS.txt" || { echo "no result of $name" >&2; exit 1; }
  log=$out/$name.log
  found=$(grep -m1 -oE 'Invariant [A-Za-z]* is violated|Temporal propert(ies were|y [A-Za-z]* was) violated' "$log") || continue
  { echo "$found"; python3 "$here/trace_summary.py" "$log"; } > "$to/counterexamples/$name.txt"
done < "$here/configurations.txt"
sed -i "s#$HOME#~#g" "$to/RESULTS.txt" "$to/counterexamples"/*.txt
ls "$to/counterexamples" | wc -l
