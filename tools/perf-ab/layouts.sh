#!/usr/bin/env bash
# Workloads in several trees, at several layouts of the tool's own binary.
#
#   tools/perf-ab/layouts.sh <workload>[,<workload>...] <label>=<tree directory> ...
#
# The page walks, the branch misses and the cycles of a process this short move with where
# one build of the tool puts its code, by more than two trees differ: a count from one
# build says which tree drew the better build. This builds each tree's tool once for every
# length of PADS, with that many bytes ahead of the program's functions (a section of its
# own in the code, which the linker is told to keep), and runs each workload in every
# binary: RUNS rounds, the trees in turn inside a round and in the other order in the next,
# and of a binary the run with the fewest of the first event is kept. It prints each tree's
# least, median and greatest count of every event over the builds, and at how many
# placements the builds are. placements.sh moves the heap and the stack and leaves the code
# where it lies; this moves the code and leaves them. Every binary is run from a path of
# one length, with address space randomization off, as in run.sh.
#
# A pad moves every function behind it by its length, rounded up to the 16 bytes functions
# are aligned to, so two pads that round to the same length are one placement built twice.
# The statics move with the code only by whole pages, once the code has grown by one. A
# build's placement is read from the size of its `.text`.
#
# EVENTS (a list for `perf stat -e`, default
# dTLB-load-misses:u,dTLB-loads:u,page-faults:u,instructions:u,cycles:u), PADS (default
# twelve lengths from 0 to 16,320, at each of the four places in a cache line), CPU (default
# 3), RUNS (default 9), PERF (default perf) and OUT (a file, one line for each workload,
# tree and pad: the size of `.text` and the kept run's counts) can be set.
set -euo pipefail

[ $# -ge 2 ] || { echo "usage: $0 <workload>[,<workload>...] <label>=<tree directory> ..." >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd -P)
workloads=${1//,/ }
shift
cpu=${CPU:-3}
runs=${RUNS:-9}
perf=${PERF:-perf}
events=${EVENTS:-dTLB-load-misses:u,dTLB-loads:u,page-faults:u,instructions:u,cycles:u}
pads=${PADS:-0 16 32 48 112 224 464 960 1968 4000 8080 16320}
command -v "$perf" >/dev/null || { echo "perf is required: set PERF or put it on PATH" >&2; exit 1; }
command -v setarch >/dev/null || { echo "setarch is required on PATH" >&2; exit 1; }
command -v readelf >/dev/null || { echo "readelf is required on PATH" >&2; exit 1; }

run_dir=${TMPDIR:-/tmp}/kovan-perf-ab-layouts
mkdir "$run_dir" 2>/dev/null ||
  { echo "$run_dir exists: another run is measuring, or one was stopped (then remove it)" >&2; exit 1; }
built=()
trap 'rm -rf "$run_dir" "${built[@]}"' EXIT
labels=()
for pair in "$@"; do
  label=${pair%%=*}
  tree=${pair#*=}
  [ "$label" != "$pair" ] && [ -d "$tree" ] || { echo "not <label>=<tree directory>: $pair" >&2; exit 2; }
  # Beside the tree's own copy of the tool, so that the tree's crates are the ones built.
  tool="$tree/tools/perf-ab-layouts"
  [ ! -e "$tool" ] || { echo "$tool exists: remove it" >&2; exit 1; }
  built+=("$tool")
  mkdir -p "$tool"
  [ ! -e "$tree/Cargo.lock" ] || cp "$tree/Cargo.lock" "$tool/"
  for pad in $pads; do
    rm -rf "$tool/src"
    cp -R "$here/Cargo.toml" "$here/src" "$tool/"
    [ "$pad" = 0 ] || python3 - "$tool/src/main.rs" "$pad" <<'PY'
import sys

path, pad = sys.argv[1], int(sys.argv[2])
source = open(path).read()
before = 'fn main() {\n'
if source.count(before) != 1:
    sys.exit(f'{path}: no single `fn main() {{` to put the pad before')
open(path, 'w').write(source.replace(
    before,
    'core::arch::global_asm!(".pushsection .text.layout_pad,\\"axR\\",@progbits", '
    f'".skip {pad}, 0xcc", ".popsection");\n\n{before}'))
PY
    (cd "$tool" && cargo build --release --target-dir "$tool/target") >&2
    binary="$run_dir/$(printf 't%03d-%05d' ${#labels[@]} "$pad")"
    cp "$tool/target/release/perf-ab" "$binary"
    text=$(readelf -SW "$binary" | awk '{ for (i = 1; i < NF; i++) if ($i == ".text") print $(i + 4) }')
    [ -n "$text" ] || { echo "no .text section in the build of $label with a pad of $pad" >&2; exit 1; }
    echo "${#labels[@]},$pad,$text" >> "$run_dir/placed"
  done
  rm -rf "$tool"
  labels+=("$label")
  echo "built $label at $(echo $pads | wc -w) layouts" >&2
done

for workload in $workloads; do
  for run in $(seq "$runs"); do
    order=$(seq 0 $((${#labels[@]} - 1)))
    [ $((run % 2)) = 1 ] || order=$(echo "$order" | sort -rn)
    for pad in $pads; do
      for i in $order; do
        setarch "$(uname -m)" -R "$perf" stat -x, -e "$events" -o "$run_dir/stat" -- \
          env -i taskset -c "$cpu" "$run_dir/$(printf 't%03d-%05d' "$i" "$pad")" "$workload" > "$run_dir/out" ||
          { echo "workload $workload failed in ${labels[$i]} with a pad of $pad" >&2; exit 1; }
        grep -qx "$workload done" "$run_dir/out" ||
          { echo "workload $workload did not run to its end in ${labels[$i]}" >&2; exit 1; }
        # value,unit,event,time running,percent running
        awk -F, -v at="$workload,$i,$pad,$run" '
          /^#/ || NF < 5 { next }
          { value = $1; if (value !~ /^[0-9]+$/ || $5 + 0 < 100) value = "not measured"
            print at "," $3 "," value }
        ' "$run_dir/stat" >> "$run_dir/samples"
      done
    done
  done
  echo "measured $workload" >&2
done

python3 - "$run_dir/samples" "$run_dir/placed" "$events" "${OUT:-}" "${labels[@]}" <<'PY'
import statistics, sys

samples, placed, out = sys.argv[1], sys.argv[2], sys.argv[4]
events = [event.split(':')[0] for event in sys.argv[3].split(',')]
labels = sys.argv[5:]
text = {}
for line in open(placed):
    tree, pad, size = line.split(',')
    text[int(tree), int(pad)] = size.strip()
runs = {}
for line in open(samples):
    workload, tree, pad, run, event, value = line.rstrip('\n').split(',')
    if value == 'not measured':
        sys.exit(f'{labels[int(tree)]}: {event} was not measured in {workload} with a pad of {pad}')
    runs.setdefault((workload, int(tree), int(pad)), {}).setdefault(int(run), {})[event.split(':')[0]] = int(value)
rows = []
for workload in dict.fromkeys(key[0] for key in runs):
    for tree, label in enumerate(labels):
        # Of each binary, the run with the fewest of the first event.
        kept = {pad: min(of.values(), key=lambda run: run[events[0]])
                for (w, t, pad), of in runs.items() if (w, t) == (workload, tree)}
        for event in events:
            each = [kept[pad][event] for pad in kept]
            places = len({text[tree, pad] for pad in kept})
            print(f'{workload} {label}: {event} least {min(each):,}, median {statistics.median(each):,.0f}, '
                  f'greatest {max(each):,}; {len(each)} builds at {places} placements')
        rows += [f'{workload},{label},{pad},{text[tree, pad]},' + ','.join(str(kept[pad][event]) for event in events)
                 for pad in sorted(kept)]
if out:
    with open(out, 'w') as file:
        file.write(','.join(['workload', 'tree', 'pad', 'text_size'] + events) + '\n' + '\n'.join(rows) + '\n')
PY
