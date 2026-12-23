#!/usr/bin/env bash
# The instructions the first use of kovan takes, checked against a budget.
#
#   .github/workflows/first-use.sh
#
# Builds the `first_use` example (release, the profile a user's build has) and runs each of
# its workloads under cachegrind, which counts the instructions the process executes: the
# same count at every run of one binary on one machine. From each count the count of the
# workload that uses no kovan is taken, so what is left is kovan's:
#
#   pin      the process's first pin(): the global table, the first page of slot groups and
#            the thread's handle (pin - none)
#   retire   that, then an Atom made, stored to once and dropped, and a flush() (retire - none)
#   threads  eight threads one after the other, each its first pin() and its exit, the
#            process's first use among them (threads - idle)
#
# A count is taken in two parts, because the C library's memset, memcpy and memmove count
# differently from one machine to the next: one instruction a byte where they run `rep stosb`
# or `rep movsb`, a few for every 32 or 64 bytes where they run wide stores.
#
#   own   the instructions outside those three functions: the same on every machine of one
#         C library and compiler
#   mem   the instructions inside them: what kovan zeroes and copies
#
# Each row of first-use-budget.txt is `workload own tolerance% mem`. A workload fails when
# its own count is above own * (1 + tolerance / 100), or its mem count above mem, which is the
# count of a machine that zeroes the table one instruction a byte, the most it can be. An own
# count more than the tolerance below its budget is reported, for the budget to be lowered.
#
# A workload that does not run to its end, or a count cachegrind does not report, fails the
# script: nothing here passes without a measurement.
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

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# One run of one workload: "<all> <mem>", every instruction the process executed and those of
# them inside memset, memcpy and memmove.
run() {
  if ! valgrind --tool=cachegrind --cache-sim=no --cachegrind-out-file="$work/out" \
      "$bin" "$1" > "$work/log" 2>&1; then
    echo "workload $1 did not run to its end under cachegrind:" >&2
    cat "$work/log" >&2
    return 1
  fi
  awk '/^fn=/ { mem = ($0 ~ /mem(set|cpy|move)/) }
       /^[0-9]+ [0-9]+$/ { all += $2; if (mem) m += $2 }
       END { if (all == 0) exit 1; print all, m + 0 }' "$work/out" ||
    { echo "cachegrind reported no count for workload $1" >&2; return 1; }
}

# The median of `runs` runs of one workload, as "<all> <mem>".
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

declare -A own mem
# split <name> <a workload's count> <the count taken from it>
split() {
  local a m b n
  read -r a m <<< "$2"
  read -r b n <<< "$3"
  own[$1]=$(((a - m) - (b - n)))
  mem[$1]=$((m - n))
  if [ "${own[$1]}" -le 0 ] || [ "${mem[$1]}" -lt 0 ]; then
    echo "workload $1 counted ${own[$1]} instructions of its own and ${mem[$1]} in memset and memcpy: not a measurement" >&2
    exit 1
  fi
}
split pin "$pin" "$none"
split retire "$retire" "$none"
split threads "$threads" "$idle"

bad=0
rows='| workload | own | budget | tolerance | mem | at most | result |
|---|---:|---:|---:|---:|---:|---|'
while read -r name limit tolerance most; do
  [ -n "${own[$name]:-}" ] ||
    { echo "first-use-budget.txt names $name, which this script does not measure" >&2; exit 1; }
  [[ "$limit" =~ ^[0-9]+$ && "$tolerance" =~ ^[0-9]+$ && "$most" =~ ^[0-9]+$ ]] ||
    { echo "first-use-budget.txt: the row of $name is not 'workload own tolerance% mem'" >&2; exit 1; }
  ceiling=$((limit + limit * tolerance / 100))
  floor=$((limit - limit * tolerance / 100))
  result=ok
  if [ "${own[$name]}" -lt "$floor" ]; then
    result="ok (own is below its budget by more than the tolerance: lower the budget)"
  fi
  if [ "${own[$name]}" -gt "$ceiling" ]; then
    result="OVER: own is above $ceiling"; bad=1
  elif [ "${mem[$name]}" -gt "$most" ]; then
    result="OVER: mem is above $most"; bad=1
  fi
  rows+=$'\n'"| $name | ${own[$name]} | $limit | $tolerance% | ${mem[$name]} | $most | $result |"
  unset "own[$name]"
done < <(grep -v '^#' "$budget" | awk 'NF')
[ "${#own[@]}" -eq 0 ] || { echo "first-use-budget.txt has no row for: ${!own[*]}" >&2; exit 1; }

printf '%s\n' "$rows"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  { echo "### First use, instructions"; echo; printf '%s\n' "$rows"; } >> "$GITHUB_STEP_SUMMARY"
fi
if [ "$bad" -ne 0 ]; then
  echo "A first use takes more instructions than its budget allows." >&2
  exit 1
fi
