#!/usr/bin/env bash
# Write proofs/tla/ci-seconds.txt, the seconds every TLA+ configuration took on a CI runner, from
# the share and mutation jobs of runs of the TLA+ workflow (the latest on master when no run id
# is given). proofs/tla/run_tlc.sh deals CI's shares by these seconds.
# Given several runs, a configuration gets the longest of its times. Runners differ in speed (a
# configuration takes up to twice as long on one as on another), so shares dealt by one run's
# seconds are uneven on the next: the share whose seconds all came from fast runners runs long.
# Dealt by the longest of several runs, every share has the same room.
#   bash tools/tla-ci-seconds.sh [run-id ...]
set -euo pipefail

repo=$(gh repo view --json nameWithOwner -q .nameWithOwner)
runs=("$@")
[ ${#runs[@]} -gt 0 ] || runs=("$(gh run list --workflow TLA+ --branch master --status success --limit 1 --json databaseId -q '.[0].databaseId')")
[ -n "${runs[0]}" ] || { echo "no successful TLA+ run on master to read" >&2; exit 1; }
out=$(git rev-parse --show-toplevel)/proofs/tla/ci-seconds.txt
tmp=$(mktemp)
for run in "${runs[@]}"; do
  one=$(mktemp)
  for job in $(gh run view "$run" --json jobs -q '.jobs[] | select(.name | test("^TLA\\+ (share|mutations) ")) | .databaseId'); do
    # A share prints one row per configuration: name, states, distinct states, seconds, ...
    gh api "repos/$repo/actions/jobs/$job/logs" --allow-escape-sequences \
      | sed 's/\x1b\[[0-9;]*m//g; s/^[0-9TZ:.-]* //' \
      | awk '$1 ~ /^[A-Z]+_[A-Za-z0-9_]+$/ && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ && $4 ~ /^[0-9]+$/ {print $1, $4}' >> "$one"
  done
  [ -s "$one" ] || { echo "run $run has no configuration rows" >&2; exit 1; }
  cat "$one" >> "$tmp"; rm -f "$one"
done
{
  if [ ${#runs[@]} -eq 1 ]; then
    echo "# Seconds each TLA+ configuration took on a CI runner, in TLA+ run ${runs[0]}."
  else
    echo "# Seconds each TLA+ configuration took on a CI runner: the longest over TLA+ runs ${runs[*]}."
  fi
  echo "# Written by tools/tla-ci-seconds.sh, not by hand; run_tlc.sh deals CI's shares by them."
  # The longest time of each configuration.
  sort -k1,1 -k2,2nr "$tmp" | awk '!seen[$1]++'
} > "$out"
rm -f "$tmp"
echo "wrote $(grep -vc '^#' "$out") configurations to $out"
