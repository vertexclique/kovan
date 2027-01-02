#!/usr/bin/env bash
# One workload in several trees, at several places of the heap and the stack.
#
#   tools/perf-ab/placements.sh <workload> <label>=<tree directory> <label>=<tree directory> ...
#
# The cycles of a short loop over one key move with where its data lies, by more than two
# trees that run the same instructions differ: a count at one place says which tree drew the
# better place. This builds each tree's tool as run.sh does and runs the workload in every
# tree in turn with the heap begun 0 to 2,088 bytes later (an allocation made before `main`
# by a preloaded library, which `cc` builds) and the stack 0 to 48 bytes lower (a variable of
# that length in the environment): 24 places, RUNS times each, the lowest count of a place
# kept. It prints each tree's least, median and greatest cycles over the places, and its
# instructions. Every binary is run from a path of one length, with address space
# randomization off, as in run.sh.
#
# With BASE=<workload> the counts of that workload at the same place are taken off first
# (`BASE=mvcc` with `mvcc-read` leaves the reads), and UNITS (default 1) divides what is left
# (`UNITS=1000000` gives one read's). Where the code lies is not moved: for that, compare
# builds of one tree.
#
# EXTRA names further events to count (a list for `perf stat -e`, as in in-turn.sh): each is
# printed as the cycles are, the lowest count of a place and then the least, median and
# greatest over the places. A data TLB or cache miss count moves with the place too.
#
# CPU (default 3), RUNS (default 5), PERF (default perf) and OUT (a file for the places, one
# line each: `tree,heap,stack,cycles,instructions` and a column for each event of EXTRA) can
# be set.
set -euo pipefail

[ $# -ge 2 ] || { echo "usage: $0 <workload> <label>=<tree directory> ..." >&2; exit 2; }
here=$(cd "$(dirname "$0")" && pwd -P)
workload=$1
shift
cpu=${CPU:-3}
runs=${RUNS:-5}
perf=${PERF:-perf}
base=${BASE:-}
units=${UNITS:-1}
extra=${EXTRA:-}
command -v "$perf" >/dev/null || { echo "perf is required: set PERF or put it on PATH" >&2; exit 1; }
command -v setarch >/dev/null || { echo "setarch is required on PATH" >&2; exit 1; }
command -v cc >/dev/null || { echo "cc is required on PATH" >&2; exit 1; }

run_dir=${TMPDIR:-/tmp}/kovan-perf-ab-places
mkdir "$run_dir" 2>/dev/null ||
  { echo "$run_dir exists: another run is measuring, or one was stopped (then remove it)" >&2; exit 1; }
trap 'rm -rf "$run_dir"' EXIT
cat > "$run_dir/shift.c" <<'C'
#include <stdlib.h>
__attribute__((constructor)) static void shift_heap(void) {
    const char *bytes = getenv("KOVAN_PERF_AB_HEAP");
    if (bytes && atoi(bytes) > 0) {
        volatile void *kept = malloc((size_t)atoi(bytes));
        (void)kept;
    }
}
C
cc -O1 -shared -fPIC -o "$run_dir/shift.so" "$run_dir/shift.c"
labels=()
for pair in "$@"; do
  label=${pair%%=*}
  tree=${pair#*=}
  [ "$label" != "$pair" ] && [ -d "$tree" ] || { echo "not <label>=<tree directory>: $pair" >&2; exit 2; }
  BUILD_ONLY=1 "$here/run.sh" "$label" "$tree" >&2
  cp "$tree/tools/perf-ab/target/release/perf-ab" "$run_dir/$(printf 't%03d' ${#labels[@]})"
  labels+=("$label")
done

for heap in 0 40 104 296 1032 2088; do
  for stack in 0 16 32 48; do
    pad=$(printf '%*s' "$stack" '' | tr ' ' x)
    for run in $(seq "$runs"); do
      for measured in $base "$workload"; do
        for i in "${!labels[@]}"; do
          setarch "$(uname -m)" -R "$perf" stat -x, -e "cycles:u,instructions:u${extra:+,$extra}" -o "$run_dir/stat" -- \
            env -i LD_PRELOAD="$run_dir/shift.so" KOVAN_PERF_AB_HEAP="$heap" S="$pad" \
            taskset -c "$cpu" "$run_dir/$(printf 't%03d' "$i")" "$measured" > "$run_dir/out" ||
            { echo "workload $measured failed in ${labels[$i]}" >&2; exit 1; }
          grep -qx "$measured done" "$run_dir/out" ||
            { echo "workload $measured did not run to its end in ${labels[$i]}" >&2; exit 1; }
          # value,unit,event,time running,percent running
          awk -F, -v at="$i,$heap,$stack,$measured" '
            /^#/ || NF < 5 { next }
            { value = $1; if (value !~ /^[0-9]+$/ || $5 + 0 < 100) value = "not measured"
              print at "," $3 "," value }
          ' "$run_dir/stat" >> "$run_dir/samples"
        done
      done
    done
    echo "measured heap +$heap, stack -$stack" >&2
  done
done

python3 - "$run_dir/samples" "$workload" "$base" "$units" "${OUT:-}" "$extra" "${labels[@]}" <<'PY'
import statistics, sys

samples, workload, base, units, out = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5]
further = [event.split(':')[0] for event in sys.argv[6].split(',') if event]
labels = sys.argv[7:]
lowest = {}
for line in open(samples):
    tree, heap, stack, measured, counter, value = line.rstrip('\n').split(',')
    key = (int(tree), int(heap), int(stack), measured, counter.split(':')[0])
    if value == 'not measured' or lowest.get(key) == 'not measured':
        lowest[key] = 'not measured'
    elif key not in lowest or int(value) < lowest[key]:
        lowest[key] = int(value)
places = sorted({key[1:3] for key in lowest})
rows = []
for tree, label in enumerate(labels):
    counts = {counter: [] for counter in ['cycles', 'instructions'] + further}
    for heap, stack in places:
        at = {}
        for counter in counts:
            value = lowest.get((tree, heap, stack, workload, counter), 'not measured')
            less = lowest.get((tree, heap, stack, base, counter), 'not measured') if base else 0
            at[counter] = None if 'not measured' in (value, less) else (value - less) / units
        if None in at.values():
            sys.exit(f'{label}: a count was not measured with the heap at +{heap} and the stack at -{stack}')
        for counter in counts:
            counts[counter].append(at[counter])
        rows.append(f'{label},{heap},{stack},' + ','.join(f'{at[counter]:.1f}' for counter in counts))
    cycles, instructions = counts['cycles'], counts['instructions']
    print(f'{label}: cycles least {min(cycles):,.1f}, median {statistics.median(cycles):,.1f}, '
          f'greatest {max(cycles):,.1f}; instructions {min(instructions):,.1f} to {max(instructions):,.1f}; '
          f'{len(places)} places')
    for counter in further:
        each = counts[counter]
        print(f'{label}: {counter} least {min(each):,.1f}, median {statistics.median(each):,.1f}, '
              f'greatest {max(each):,.1f}')
if out:
    with open(out, 'w') as file:
        file.write(','.join(['tree', 'heap', 'stack', 'cycles', 'instructions'] + further) + '\n'
                   + '\n'.join(rows) + '\n')
PY
