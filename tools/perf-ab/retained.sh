#!/usr/bin/env bash
# The bytes each structure holds under a producer and a consumer, built in one tree of kovan
# (src/bin/retained.rs says what is counted).
#
#   tools/perf-ab/retained.sh <label> <tree directory>
#
# Builds as run.sh does and writes results/<label>-retained.csv beside this script,
# `workload,peak_bytes,ops_per_second`.
#
# With COUNT_ROUNDS set above 0 it also counts each workload under `perf stat -r RUNS`, that many
# times, and writes results/<label>-retained-counts.csv, `workload,round,instructions_u,cycles_u`
# (user-mode means of RUNS runs). Instructions hold on a machine with other work, where the rate
# does not. CPUS (default 2,3), RUNS (default 5) and PERF (default perf) can be set.
set -euo pipefail

[ $# -eq 2 ] || { echo "usage: $0 <label> <tree directory>" >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd -P)
tree=$(cd "$2" && pwd -P)
BUILD_ONLY=1 "$here/run.sh" "$1" "$tree"
mkdir -p "$here/results"
retained=$tree/tools/perf-ab/target/release/retained
"$retained" > "$here/results/$1-retained.csv"
echo "$here/results/$1-retained.csv"

rounds=${COUNT_ROUNDS:-0}
[ "$rounds" -gt 0 ] || exit 0
perf=${PERF:-perf}
command -v "$perf" >/dev/null || { echo "perf is required: set PERF or put it on PATH" >&2; exit 1; }
counts=$here/results/$1-retained-counts.csv
stat=$(mktemp)
trap 'rm -f "$stat"' EXIT
echo "workload,round,instructions_u,cycles_u" > "$counts"
for workload in $(tail -n +2 "$here/results/$1-retained.csv" | cut -d, -f1); do
  for round in $(seq 1 "$rounds"); do
    "$perf" stat -x, -r "${RUNS:-5}" -e instructions:u,cycles:u -o "$stat" -- \
      taskset -c "${CPUS:-2,3}" "$retained" "$workload" > /dev/null
    echo "$workload,$round,$(awk -F, '!/^#/ && NF > 3 {printf "%s%s", sep, $1; sep = ","}' "$stat")" >> "$counts"
  done
done
echo "$counts"
