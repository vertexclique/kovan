#!/usr/bin/env bash
# collect.sh <dir>: after check.sh, validate.sh and controls.sh: what a reader needs of
# their output, written to <dir>: RESULTS.txt (one line a configuration), and for every
# configuration that found a violation its counterexample, one line a step
# (counterexamples/<configuration>.txt). Takes OUT of run.sh. The machine's home
# directory is replaced by ~ in what is written.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; to=${1:?where to write}
mkdir -p "$to/counterexamples"; rm -f "$to/counterexamples"/*.txt
cp "$out/RESULTS.txt" "$to/RESULTS.txt"
for log in "$out"/MC*.log; do
  name=$(basename "$log" .log)
  what=$(grep -m1 -oE '(Invariant|property) [A-Za-z]* (is|was) violated|Deadlock reached' "$log") || continue
  { echo "$what"; python3 "$here/trace_summary.py" "$log"; } \
    > "$to/counterexamples/$name.txt"
done
sed -i "s#$HOME#~#g" "$to/RESULTS.txt" "$to/counterexamples"/*.txt
ls "$to/counterexamples" | wc -l
