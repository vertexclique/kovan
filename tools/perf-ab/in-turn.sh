#!/usr/bin/env bash
# Every workload in several trees in turn, for a machine that also runs other work.
#
#   tools/perf-ab/in-turn.sh <label>=<tree directory> <label>=<tree directory> ...
#
# run.sh measures one tree after the other, so on a machine that is not quiet its cycles say
# more about the minute than about the tree. This builds each tree's tool as run.sh does, then
# runs each workload in every tree in turn, RUNS times, and keeps the lowest count of each
# tree: the run the other work disturbed least. Every binary is run from a path of one
# length, with no environment and address space randomization off, as in run.sh.
#
# Writes results/cycles.csv beside this script: `workload,counter,<label>,<label>,...` with
# the user-mode cycles and instructions of the whole process, and the events named in EXTRA
# (a list for `perf stat -e`; a store-to-load conflict counter shows what an instruction
# count does not, `ls_bad_status2.stli_other:u` on AMD Zen). A counter the machine did not
# count in a run is `not measured`.
#
# With WALL=1 it counts nothing and needs no `perf`: it writes results/wall.csv, the
# nanoseconds from the start of each process to its end, for a quiet machine without counters.
#
# CPU (default 3), RUNS (default 9), PERF (default perf), WORKLOADS and OUT (the file to
# write) can be set.
set -euo pipefail

[ $# -ge 1 ] || { echo "usage: $0 <label>=<tree directory> ..." >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd -P)
cpu=${CPU:-3}
runs=${RUNS:-9}
perf=${PERF:-perf}
wall=${WALL:-}
out=${OUT:-$here/results/cycles.csv}
[ -z "$wall" ] || out=${OUT:-$here/results/wall.csv}
events="cycles:u,instructions:u${EXTRA:+,$EXTRA}"
workloads=${WORKLOADS:-"none idle-threads pin-first pin-loop atom-load atom-store threads map-chained
  map-hopscotch map-chained-fill map-hopscotch-fill map-chained-small map-hopscotch-small
  map-chained-small-get map-hopscotch-small-get queue-array queue-seg disruptor-publish
  disruptor-publish-multi disruptor-pass disruptor-pass-yield disruptor-pass-block
  disruptor-pass-own disruptor-pass-multi disruptor-pass-multi-block channel-unbounded
  channel-bounded stm mvcc mvcc-read mvcc-committed
  mvcc-serializable mvcc-fill mvcc-collect mvcc-keys mvcc-watermark mvcc-watermark-flight
  mvcc-horizon mvcc-horizon-held"}
[ -n "$wall" ] || command -v "$perf" >/dev/null ||
  { echo "perf is required: set PERF or put it on PATH, or set WALL=1" >&2; exit 1; }
command -v setarch >/dev/null || { echo "setarch is required on PATH" >&2; exit 1; }

run_dir=${TMPDIR:-/tmp}/kovan-perf-ab-turn
mkdir "$run_dir" 2>/dev/null ||
  { echo "$run_dir exists: another run is measuring, or one was stopped (then remove it)" >&2; exit 1; }
trap 'rm -rf "$run_dir"' EXIT
labels=()
for pair in "$@"; do
  label=${pair%%=*}
  tree=${pair#*=}
  [ "$label" != "$pair" ] && [ -d "$tree" ] || { echo "not <label>=<tree directory>: $pair" >&2; exit 2; }
  BUILD_ONLY=1 "$here/run.sh" "$label" "$tree" >&2
  cp "$tree/tools/perf-ab/target/release/perf-ab" "$run_dir/$(printf 't%03d' ${#labels[@]})"
  labels+=("$label")
done

for run in $(seq "$runs"); do
  for workload in $workloads; do
    for i in "${!labels[@]}"; do
      bin="$run_dir/$(printf 't%03d' "$i")"
      if [ -n "$wall" ]; then
        start=$(date +%s%N)
        setarch "$(uname -m)" -R env -i taskset -c "$cpu" "$bin" "$workload" > "$run_dir/out" ||
          { echo "workload $workload failed in ${labels[$i]}" >&2; exit 1; }
        echo "$workload,wall-ns,$i,$(($(date +%s%N) - start))" >> "$run_dir/samples"
      else
        setarch "$(uname -m)" -R "$perf" stat -x, -e "$events" -o "$run_dir/stat" -- \
          env -i taskset -c "$cpu" "$bin" "$workload" > "$run_dir/out" ||
          { echo "workload $workload failed in ${labels[$i]}" >&2; exit 1; }
        # value,unit,event,time running,percent running
        awk -F, -v workload="$workload" -v tree="$i" '
          /^#/ || NF < 5 { next }
          { value = $1; if (value !~ /^[0-9]+$/ || $5 + 0 < 100) value = "not measured"
            print workload "," $3 "," tree "," value }
        ' "$run_dir/stat" >> "$run_dir/samples"
      fi
      grep -qx "$workload done" "$run_dir/out" ||
        { echo "workload $workload did not run to its end in ${labels[$i]}" >&2; exit 1; }
    done
  done
  echo "measured run $run of $runs" >&2
done

python3 - "$run_dir/samples" "${labels[@]}" > "$out" <<'PY'
import sys

labels = sys.argv[2:]
lowest = {}
for line in open(sys.argv[1]):
    workload, counter, tree, value = line.rstrip('\n').split(',')
    row = lowest.setdefault((workload, counter), [None] * len(labels))
    tree = int(tree)
    if value == 'not measured' or row[tree] == 'not measured':
        row[tree] = 'not measured'
    elif row[tree] is None or int(value) < row[tree]:
        row[tree] = int(value)
print('workload,counter,' + ','.join(labels))
for (workload, counter), row in lowest.items():
    print(f'{workload},{counter},' + ','.join(str(v) for v in row))
PY
echo "$out"
