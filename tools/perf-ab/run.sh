#!/usr/bin/env bash
# The counts of every workload of this tool, built in one tree of kovan.
#
#   tools/perf-ab/run.sh <label> <tree directory>
#
# Copies this tool into <tree>/tools/perf-ab if the tree has none, builds it there in release
# and runs each workload on one CPU under `perf stat -r`, in two groups of events so that
# the hardware counters are not multiplexed. The whole list is gone through ROUNDS times, so
# that each workload is sampled at different moments. Writes results/<label>.csv beside this
# script, `workload,counter,mean,spread_percent`: the median of the rounds' means, and the
# distance between the highest and the lowest round as a percentage of it, which is what one
# batch's own spread does not show. A counter the machine cannot count, or counted only part
# of the time, in any round, is `not measured`.
#
# CPU (default 3), RUNS (default 5), ROUNDS (default 7) and PERF (default perf) can be set.
# WORKLOADS names the workloads to run in place of all of them; `none` must be among them
# for compare.py.
set -euo pipefail

[ $# -eq 2 ] || { echo "usage: $0 <label> <tree directory>" >&2; exit 2; }
label=$1
tree=$(cd "$2" && pwd -P)
here=$(cd "$(dirname "$0")" && pwd -P)
cpu=${CPU:-3}
runs=${RUNS:-5}
rounds=${ROUNDS:-7}
perf=${PERF:-perf}
[[ "$runs" =~ ^[2-9]$|^[1-9][0-9]+$ ]] || { echo "RUNS must be 2 or more, not '$runs'" >&2; exit 2; }
[[ "$rounds" =~ ^[2-9]$|^[1-9][0-9]+$ ]] || { echo "ROUNDS must be 2 or more, not '$rounds'" >&2; exit 2; }

tool="$tree/tools/perf-ab"
if [ ! -e "$tool" ]; then
  mkdir -p "$tool"
  cp -R "$here/Cargo.toml" "$here/src" "$tool/"
elif ! { cmp -s "$here/Cargo.toml" "$tool/Cargo.toml" && diff -rq "$here/src" "$tool/src" >/dev/null; }; then
  echo "$tool is not this tool: remove it, so that both trees are measured by the same source" >&2
  exit 1
fi
# The tree's own dependency versions.
[ -e "$tool/Cargo.lock" ] || [ ! -e "$tree/Cargo.lock" ] || cp "$tree/Cargo.lock" "$tool/"
# From inside the tree, so that its .cargo/config.toml applies.
(cd "$tool" && cargo build --release --target-dir "$tool/target")
# retained.sh asks for the build alone.
[ -z "${BUILD_ONLY:-}" ] || exit 0
command -v "$perf" >/dev/null || { echo "perf is required: set PERF or put it on PATH" >&2; exit 1; }
command -v setarch >/dev/null || { echo "setarch is required on PATH" >&2; exit 1; }
# Every tree's binary is run from one path and with no environment: the instructions of a
# workload move with the length of the path its binary is started from, and with what the
# environment holds (`atom-store` and `stm` by 0.4 percent between a path of 16 characters
# and one of 35, the same binary).
run_dir=${TMPDIR:-/tmp}/kovan-perf-ab
mkdir "$run_dir" 2>/dev/null ||
  { echo "$run_dir exists: another run is measuring, or one was stopped (then remove it)" >&2; exit 1; }
trap 'rm -rf "$run_dir"' EXIT
cp "$tool/target/release/perf-ab" "$run_dir/perf-ab"
bin="$run_dir/perf-ab"

workloads=${WORKLOADS:-"none idle-threads pin-first pin-loop atom-load atom-store threads map-chained
  map-hopscotch map-chained-fill map-hopscotch-fill map-chained-small map-hopscotch-small
  map-chained-small-get map-hopscotch-small-get queue-array queue-seg disruptor-publish
  disruptor-publish-multi disruptor-pass disruptor-pass-yield disruptor-pass-block
  disruptor-pass-own disruptor-pass-multi disruptor-pass-multi-block channel-unbounded
  channel-bounded stm mvcc mvcc-read mvcc-committed
  mvcc-serializable mvcc-fill mvcc-collect mvcc-keys mvcc-watermark mvcc-watermark-flight
  mvcc-horizon mvcc-horizon-held"}
groups=(
  "instructions:u,cycles:u,page-faults,minor-faults,major-faults"
  "dTLB-load-misses:u,dTLB-store-misses:u,iTLB-load-misses:u,L1-icache-load-misses:u,branch-misses:u"
)

work=$(mktemp -d)
trap 'rm -rf "$work" "$run_dir"' EXIT
for round in $(seq "$rounds"); do
  for workload in $workloads; do
    for events in "${groups[@]}"; do
      # Address space randomization off, for perf and what it runs: with it on, the page
      # faults and TLB misses of one binary move by several percent between runs.
      setarch "$(uname -m)" -R "$perf" stat -x, -r "$runs" -e "$events" -o "$work/stat" -- \
        env -i taskset -c "$cpu" "$bin" "$workload" > "$work/out" ||
        { echo "workload $workload failed" >&2; exit 1; }
      # perf answers the status of the last run only, so every run must have said it ended.
      done_lines=$(grep -cx "$workload done" "$work/out" || true)
      [ "$done_lines" -eq "$runs" ] ||
        { echo "workload $workload ran to its end $done_lines of $runs times" >&2; exit 1; }
      # value,unit,event,spread%,time running,percent running
      awk -F, -v workload="$workload" -v events="$events" '
        BEGIN { n = split(events, want, ",") }
        /^#/ || NF < 6 { next }
        {
          i++
          event = $3; asked = want[i]
          sub(/:u$/, "", event); sub(/:u$/, "", asked)
          if (event != asked) { print "perf reported " $3 " where " want[i] " was asked" > "/dev/stderr"; bad = 1; exit 1 }
          mean = $1
          if (mean !~ /^[0-9.]+$/ || $6 + 0 < 100) mean = "not measured"
          print workload "," want[i] "," mean
        }
        END { if (!bad && i != n) { print "perf reported " i " of " n " events" > "/dev/stderr"; exit 1 } }
      ' "$work/stat" >> "$work/samples"
    done
  done
  echo "measured round $round of $rounds" >&2
done
# One row per workload and counter: the median of its rounds and the range around it.
python3 - "$work/samples" > "$work/csv" <<'PY'
import statistics
import sys

samples = {}
with open(sys.argv[1]) as f:
    for line in f:
        workload, counter, mean = line.rstrip('\n').split(',')
        samples.setdefault((workload, counter), []).append(mean)
print('workload,counter,mean,spread_percent')
for (workload, counter), means in samples.items():
    if 'not measured' in means:
        print(f'{workload},{counter},not measured,')
        continue
    values = [float(m) for m in means]
    median = statistics.median(values)
    spread = (max(values) - min(values)) / median * 100 if median else 0.0
    print(f'{workload},{counter},{median:.0f},{spread:.2f}')
PY
mkdir -p "$here/results"
cp "$work/csv" "$here/results/$label.csv"
echo "$here/results/$label.csv"
