#!/usr/bin/env bash
# check.sh [workers]: every configuration of MC.tla under TLC, one after the other, and one
# line a configuration in $OUT/RESULTS.txt: what TLC found, what the configuration is
# expected to find (EXPECTED below), and how much it searched. Takes the environment of
# run.sh. A search stopped by its time limit is reported as not finished, never as a pass.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; mkdir -p "$out"
workers=${1:-8}
results=$out/RESULTS.txt; : > "$results"
run() { # configuration seconds expected [more TLC arguments]
  local name=$1 cap=$2 expect=$3; shift 3
  local t0=$SECONDS
  "$here/run.sh" "$name" "$workers" "$cap" "$@" > /dev/null
  local log=$out/$name.log found states
  found=$(grep -o 'Invariant [A-Za-z]* is violated' "$log" | head -1 | awk '{print $2}')
  states=$(grep -o '[0-9,]* distinct states found' "$log" | tail -1)
  [ -z "$states" ] && states=$(grep -o 'Progress: [0-9,]* states checked, [0-9,]* traces generated' "$log" | tail -1)
  if [ -n "$found" ]; then outcome="violated $found"
  elif grep -q 'Model checking completed. No error has been found' "$log"; then outcome="no violation, search complete"
  elif grep -q '^Error: ' "$log"; then outcome="TLC error: $(grep -m1 '^Error: ' "$log" | cut -c1-120)"
  else outcome="no violation found, search NOT finished (stopped at ${cap}s)"; fi
  local verdict=UNEXPECTED
  case "$expect:$outcome" in
    none:no\ violation,\ search\ complete) verdict=as-expected ;;
    walks:no\ violation\ found*) verdict=as-expected ;;
    none:no\ violation\ found*) verdict=unfinished ;;
    *) [ "$outcome" = "violated $expect" ] && verdict=as-expected ;;
  esac
  printf '%-32s %-12s %s; expected %s; %s; %ss\n' "$name" "$verdict" "$outcome" "$expect" "${states:-no count}" "$((SECONDS - t0))" | tee -a "$results"
}
# EXPECTED: none = the invariants hold; walks = random walks, stopped by the time limit;
# a name = the invariant that a known defect of the ledger (../defect-ledger.json, the
# MC_hunt_guard_* and MC_hunt_exit_exhaustion configurations) or a defect planted in the
# model (MC_seeded_*) has to violate.
run MC_hunt_guard_exhaustion       600 GuardImpliesActive
run MC_hunt_guard_exhaustion_free  600 NoFreeUnderGuard
run MC_hunt_guard_exit             600 GuardImpliesActive
run MC_hunt_guard_exit_free        600 NoFreeUnderGuard
run MC_hunt_guard_exit_late        600 PostExitGuardActive
run MC_hunt_guard_exit_late_free   600 NoFreeUnderPostExitGuard
run MC_hunt_exit_exhaustion        600 NoAbort
run MC_hunt_id_stale               600 NoPanic
run MC_seeded_table_store          600 TableOne
run MC_seeded_page_store           600 PageWholeWhenPublished
run MC_seeded_no_zero              600 PageWholeWhenPublished
run MC_seeded_short_page           600 PageWholeWhenPublished
run MC_seeded_id_before_page       600 PageBeforeId
run MC_seeded_claim_stale          600 IdUnique
run MC_seeded_fresh_store          600 IdUnique
run MC_hunt_firstuse               900 none
run MC_hunt_firstuse_scan          600 none
run MC                             600 none
run MC_hunt_exit                   600 none
run MC_sim_handover                240 walks -simulate -depth 400
run MC_sim                         240 walks -simulate -depth 800
