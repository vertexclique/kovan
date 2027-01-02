#!/usr/bin/env bash
# collect.sh <dir>: after check.sh: what a reader needs of its output, written to <dir>:
# RESULTS.txt (one line a configuration), and for every configuration that found a violation
# its counterexample, one line a step (counterexamples/<configuration>.txt, trace_summary.py).
# Takes OUT of run.sh. The machine's home directory is replaced by ~ in what is written.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; to=${1:?where to write}
mkdir -p "$to/counterexamples"; rm -f "$to/counterexamples"/*.txt
cp "$out/RESULTS.txt" "$to/RESULTS.txt"
while read -r name _; do
  log=$out/$name.log
  what=$(grep -oE -m1 'Invariant [A-Za-z]* is violated|property [A-Za-z]* was violated' "$log") || continue
  { echo "$what"; python3 "$here/trace_summary.py" "$log"; } > "$to/counterexamples/$name.txt"
done < "$out/RESULTS.txt"
sed -i "s#$HOME#~#g" "$to/RESULTS.txt" "$to/counterexamples"/*.txt
echo "$(ls "$to/counterexamples" | wc -l) counterexamples"
