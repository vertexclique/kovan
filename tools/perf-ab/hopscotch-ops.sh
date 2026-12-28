#!/usr/bin/env bash
# What one operation of `HopscotchMap` costs, operation by operation, built in one tree of
# kovan: the tree's own bench (kovan-map/benches/hopscotch_ops.rs) in its probe mode, with the
# counters of `perf stat` running only while the measured operations do.
#
#   tools/perf-ab/hopscotch-ops.sh <label> <tree directory> [filter]
#
# Writes results/<label>-hopscotch-ops.csv beside this script, one row a workload:
# `id,instructions,branches,branch_misses,cycles,ns`, each for one operation and the lowest of
# RUNS runs. The ids are those criterion prints. `filter` is an extended regular expression
# over them; without one every workload of one thread runs (the others count what the threads
# do to each other, which changes from run to run).
#
# OPS (default 2000000), RUNS (default 3), CPU (default 3) and PERF (default perf) can be set.
# BIN names a bench binary built before: it is counted and the tree is not built (a build kept
# from a commit, say).
# Instructions and branches hold on a machine with other work; cycles and ns do not.
set -euo pipefail

[ $# -ge 2 ] || { echo "usage: $0 <label> <tree directory> [filter]" >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd -P)
filter=${3:-}
perf=${PERF:-perf}
ops=${OPS:-2000000}
command -v "$perf" >/dev/null || { echo "perf is required: set PERF or put it on PATH" >&2; exit 1; }

bin=${BIN:-}
if [ -z "$bin" ]; then
  tree=$(cd "$2" && pwd -P)
  bin=$(cd "$tree" && CARGO_TERM_COLOR=never cargo bench -p kovan-map --bench hopscotch_ops --no-run 2>&1 |
    sed -n 's/^ *Executable .*(\(.*hopscotch_ops-[0-9a-f]*\))$/\1/p' | tail -n 1)
  [ -n "$bin" ] || { echo "the bench hopscotch_ops did not build in $tree" >&2; exit 1; }
  case $bin in /*) ;; *) bin=$tree/$bin ;; esac
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkfifo "$work/ctl" "$work/ack"

mkdir -p "$here/results"
out=$here/results/$1-hopscotch-ops.csv
echo "id,instructions,branches,branch_misses,cycles,ns" > "$out"
"$bin" --bench --list 2>/dev/null | sed -n 's/: bench\(mark\)\{0,1\}$//p' | while read -r id; do
  if [ -n "$filter" ]; then
    echo "$id" | grep -Eq -- "$filter" || continue
  else
    case $id in */t[0-9]*) [ "${id##*/t}" = 1 ] || continue ;; esac
  fi
  for _ in $(seq 1 "${RUNS:-3}"); do
    HOPSCOTCH_PROBE=$id HOPSCOTCH_OPS=$ops \
      HOPSCOTCH_PERF_CTL=$work/ctl HOPSCOTCH_PERF_ACK=$work/ack \
      taskset -c "${CPU:-3}" "$perf" stat -x, -D -1 --control "fifo:$work/ctl,$work/ack" \
      -e instructions:u,branches:u,branch-misses:u,cycles:u -o "$work/stat" -- "$bin" \
      > "$work/said" < /dev/null
    # "<id>: <ops> ops, <ns> ns/op", then perf's `value,unit,event,...` rows.
    awk -F, -v said="$(cat "$work/said")" '
      BEGIN { n = split(said, word, " "); done = word[n - 3]; ns = word[n - 1] }
      !/^#/ && NF > 3 { split($3, name, ":"); per[name[1]] = $1 / done }
      END { printf "%.2f,%.2f,%.4f,%.2f,%s\n", per["instructions"], per["branches"], per["branch-misses"], per["cycles"], ns }
    ' "$work/stat"
  done | awk -F, -v id="$id" '
    { for (i = 1; i <= NF; i++) if (NR == 1 || $i < low[i]) low[i] = $i }
    END { printf "%s,%s,%s,%s,%s,%s\n", id, low[1], low[2], low[3], low[4], low[5] }
  ' >> "$out"
done
echo "$out"
