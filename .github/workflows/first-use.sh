#!/usr/bin/env bash
# The instructions the first use of kovan takes, checked against a budget.
#
#   .github/workflows/first-use.sh
#
# Builds the `first_use` example (release, the profile a user's build has) and runs each of
# its workloads under callgrind, which counts the instructions the process executes and says
# which object each one ran in. From each count the count of the workload that uses no kovan
# is taken, so what is left is kovan's:
#
#   pin      the process's first pin(): the global table, the first page of slot groups and
#            the thread's handle (pin - none)
#   retire   that, then an Atom made, stored to once and dropped, and a flush() (retire - none)
#   threads  eight threads one after the other, each its first pin() and its exit, the
#            process's first use among them (threads - idle)
#
# A count is taken in parts, because only some of it is the same on every machine:
#
#   own     the instructions in the program itself (kovan, and the standard library built
#           into it): the same on every machine, for one compiler
#   mem     the instructions inside memset, memcpy and memmove: what kovan zeroes and copies.
#           The C library runs them one instruction a byte on one machine (`rep stosb`,
#           `rep movsb`) and a few for every 32 or 64 bytes on the next (wide stores)
#   allocs  the calls the program makes to the allocator: the same on every machine
#   lib     the rest: the C library's allocator, its thread start and exit, the loader. One
#           build counted 3,324 and 3,840 for `threads` on two versions of the C library,
#           with the same own count on both, so this part is printed and not judged
#
# Each row of first-use-budget.txt is `workload own tolerance% mem allocs`. A workload fails
# when its own count is above own * (1 + tolerance / 100), its mem count above mem (the count
# of a machine that zeroes the table one instruction a byte, the most it can be), or its
# allocs above allocs. An own count more than the tolerance below its budget, or fewer
# allocs, is reported, for the budget to be lowered.
#
# A workload that does not run to its end, a count callgrind does not report, or parts that
# do not add up to its total, fail the script: nothing here passes without a measurement.
#
# RUNS (default 3) runs of each workload, the median taken. Needs valgrind on PATH.
set -euo pipefail

command -v valgrind >/dev/null || { echo "valgrind is required on PATH" >&2; exit 1; }
here="$(cd "$(dirname "$0")" && pwd)"
budget="$here/first-use-budget.txt"
[ -f "$budget" ] || { echo "$budget not found, so no count was checked." >&2; exit 1; }
runs="${RUNS:-3}"
[[ "$runs" =~ ^[1-9][0-9]*$ ]] || { echo "RUNS must be a count of runs, not '$runs'" >&2; exit 1; }

export RUSTFLAGS="${RUSTFLAGS:--C target-feature=+cmpxchg16b}"
cargo build --release -p kovan --example first_use
bin="${CARGO_TARGET_DIR:-target}/release/examples/first_use"
[ -x "$bin" ] || { echo "$bin was not built." >&2; exit 1; }
# As callgrind names the program's object: by its whole path.
bin="$(cd "$(dirname "$bin")" && pwd -P)/first_use"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# One run of one workload: "<own> <mem> <allocs> <lib>", the instructions in the program
# itself, those inside memset, memcpy and memmove, the program's calls to the allocator, and
# the instructions everywhere else.
run() {
  if ! valgrind --tool=callgrind --compress-strings=no --compress-pos=no \
      --callgrind-out-file="$work/out" "$bin" "$1" > "$work/log" 2>&1; then
    echo "workload $1 did not run to its end under callgrind:" >&2
    cat "$work/log" >&2
    return 1
  fi
  # `ob=` names the object the functions after it are in. The cost line after a `calls=` is
  # the callee's whole cost, already counted where the callee ran.
  awk -v bin="$bin" '
    /^ob=/ { own = (substr($0, 4) == bin); seen += own; next }
    /^fn=/ { mem = ($0 ~ /mem(set|cpy|move)/); next }
    /^cfn=/ { callee = substr($0, 5); next }
    /^calls=/ {
      skip = 1
      if (own && callee ~ /^(__libc_)?(malloc|calloc|realloc|memalign|posix_memalign|aligned_alloc)$/) {
        split($0, c, /[= ]/)
        allocs += c[2]
      }
      next
    }
    /^[0-9]+ [0-9]+$/ {
      if (skip) { skip = 0; next }
      if (mem) m += $2; else if (own) o += $2; else lib += $2
    }
    /^totals: / { total = $2 }
    END {
      if (!seen || o == 0 || allocs == 0 || o + m + lib != total) exit 1
      print o, m, allocs, lib
    }' "$work/out" ||
    { echo "callgrind reported no count for the program in workload $1" >&2; return 1; }
}

# The median of `runs` runs of one workload, as "<own> <mem> <allocs> <lib>".
count() {
  local i one all=""
  for i in $(seq "$runs"); do
    one=$(run "$1") || return 1
    all+="$one"$'\n'
  done
  printf '%s' "$all" | sort -n | awk '{ a[NR] = $0 } END { print a[int((NR + 1) / 2)] }'
}

# Plain assignments: a count that fails ends the script here.
none=$(count none)
idle=$(count idle)
pin=$(count pin)
retire=$(count retire)
threads=$(count threads)

declare -A own mem allocs lib
# split <name> <a workload's count> <the count taken from it>
split() {
  local a m c l b n d k
  read -r a m c l <<< "$2"
  read -r b n d k <<< "$3"
  own[$1]=$((a - b))
  mem[$1]=$((m - n))
  allocs[$1]=$((c - d))
  lib[$1]=$((l - k))
  if [ "${own[$1]}" -le 0 ] || [ "${mem[$1]}" -lt 0 ] || [ "${allocs[$1]}" -lt 0 ]; then
    echo "workload $1 counted ${own[$1]} instructions of its own, ${mem[$1]} in memset and memcpy and ${allocs[$1]} allocations: not a measurement" >&2
    exit 1
  fi
}
split pin "$pin" "$none"
split retire "$retire" "$none"
split threads "$threads" "$idle"

bad=0
rows='| workload | own | budget | tolerance | mem | at most | allocs | at most | lib | result |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|'
while read -r name limit tolerance most calls; do
  [ -n "${own[$name]:-}" ] ||
    { echo "first-use-budget.txt names $name, which this script does not measure" >&2; exit 1; }
  [[ "$limit" =~ ^[0-9]+$ && "$tolerance" =~ ^[0-9]+$ && "$most" =~ ^[0-9]+$ && "$calls" =~ ^[0-9]+$ ]] ||
    { echo "first-use-budget.txt: the row of $name is not 'workload own tolerance% mem allocs'" >&2; exit 1; }
  ceiling=$((limit + limit * tolerance / 100))
  floor=$((limit - limit * tolerance / 100))
  result=ok
  if [ "${own[$name]}" -lt "$floor" ]; then
    result="ok (own is below its budget by more than the tolerance: lower the budget)"
  elif [ "${allocs[$name]}" -lt "$calls" ]; then
    result="ok (fewer allocs than its budget: lower the budget)"
  fi
  if [ "${own[$name]}" -gt "$ceiling" ]; then
    result="OVER: own is above $ceiling"; bad=1
  elif [ "${mem[$name]}" -gt "$most" ]; then
    result="OVER: mem is above $most"; bad=1
  elif [ "${allocs[$name]}" -gt "$calls" ]; then
    result="OVER: allocs are above $calls"; bad=1
  fi
  rows+=$'\n'"| $name | ${own[$name]} | $limit | $tolerance% | ${mem[$name]} | $most | ${allocs[$name]} | $calls | ${lib[$name]} | $result |"
  unset "own[$name]"
done < <(grep -v '^#' "$budget" | awk 'NF')
[ "${#own[@]}" -eq 0 ] || { echo "first-use-budget.txt has no row for: ${!own[*]}" >&2; exit 1; }

printf '%s\n' "$rows"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  { echo "### First use, instructions"; echo; printf '%s\n' "$rows"; } >> "$GITHUB_STEP_SUMMARY"
fi
if [ "$bad" -ne 0 ]; then
  echo "A first use takes more instructions or allocations than its budget allows." >&2
  exit 1
fi
