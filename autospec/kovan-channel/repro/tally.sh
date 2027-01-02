#!/usr/bin/env bash
# tally.sh <runs> <tree>: runs every reproduction (this crate and shuttle/) that many times
# and prints, for results/tally.txt under the title <tree>, how many runs gave each result,
# how often each message was printed (N: a number that differs from run to run), and in which
# round each run met a race. JOBS: cargo's build jobs (default 4). KEEP: a file that gets the
# output of every run; with 0 runs, the file to read.
set -u
here=$(cd "$(dirname "$0")" && pwd)
runs=${1:?how many runs}; tree=${2:?which tree this is}
log=${KEEP:-$(mktemp)}; [ "$runs" = 0 ] || : > "$log"
[ -n "${KEEP:-}" ] || trap 'rm -f "$log"' EXIT
for crate in "" shuttle; do
  for ((i = 0; i < runs; i++)); do
    (cd "$here/$crate" && timeout -k 10 900 cargo test --release --no-fail-fast -j "${JOBS:-4}" 2>&1 < /dev/null)
    [ $? -ge 124 ] && echo "test a run that did not end in 900 s ... FAILED"
  done | sed "s#^test #test ${crate:+$crate::}#" >> "$log"
done
echo "== $tree: number of runs with each result"
grep -E '^test .* \.\.\. (ok|FAILED|ignored(, .*)?)$' "$log" | sort | uniq -c
echo
echo "== $tree: the messages of the failing tests, with the number of times each was printed"
# The line after "panicked at", and the two sides of a comparison with it.
awk '/ panicked at / { getline line; if (line ~ /^assertion `/) { getline left; getline right; line = line left right } print line }
     /^error\[E[0-9]+\]: / { print }' "$log" |
  sed -E 's#/[^ ]*/kovan-agents/[^/ ]*/##g; s/  */ /g; s/^round [0-9]+: /round N: /
    s/^(round N: )[0-9]+( of 8 .* with )[0-9]+/\1N\2N/; s/(in this round .* left: Some\()[0-9]+/\1N/' |
  cut -c1-240 | sort | uniq -c
echo
echo "== $tree: the round in which each run met the race, in ascending order"
awk '/ panicked at / { split($0, quoted, "\047"); getline line; n = ""
       if (line ~ /^round [0-9]+: /) { split(line, word, /[ :]/); n = word[2] }
       else if (line ~ / in this round /) { getline n; gsub(/[^0-9]/, "", n) }
       if (n != "") print quoted[2], n }' "$log" | sort -k1,1 -k2,2n |
  awk '$1 != test { if (test) print ""; test = $1; printf "     %s:", test } { printf " %s", $2 } END { print "" }'
