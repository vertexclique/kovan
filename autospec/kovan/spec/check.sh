#!/usr/bin/env bash
# check.sh [workers] [configuration ...]: every configuration of MC.tla under TLC (or the ones
# named), one after the other, and one line a configuration in $OUT/RESULTS.txt: what TLC found,
# what the configuration is expected to find (EXPECTED below), and how much it searched. Takes
# the environment of run.sh. A search stopped by its time limit is reported as not finished,
# never as a pass.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; mkdir -p "$out"
workers=${1:-8}; shift $(( $# < 1 ? $# : 1 ))
only=" $* "
results=$out/RESULTS.txt; : > "$results"
run() { # configuration seconds expected [more TLC arguments]
  local name=$1 cap=$2 expect=$3; shift 3
  if [ "$only" != "  " ] && [[ $only != *" $name "* ]]; then return; fi
  local t0=$SECONDS
  NAME=$name "$here/run.sh" "${name%.full}" "$workers" "$cap" "$@" > /dev/null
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
  printf '%-38s %-12s %s; expected %s; %s; %ss\n' "$name" "$verdict" "$outcome" "$expect" "${states:-no count}" "$((SECONDS - t0))" | tee -a "$results"
}
every() { # as run, with every interleaving searched: LocalFirst = FALSE (MC.tla, Private)
  local name=$1; shift
  SET='LocalFirst = FALSE' run "$name.full" "$@"
}
# EXPECTED: none = the invariants hold; walks = random walks, stopped by the time limit; a name
# = the invariant that has to be violated, by a defect the code had or one planted in the model
# (MC_seeded_*), or by what the code says it leaves (MC_hunt_id_words).

# The code as it is.
run MC                                     600 none
run MC_hunt_firstuse                       600 none
run MC_hunt_firstuse_scan                  600 none
run MC_hunt_exit                           600 none
run MC_hunt_guard_exhaustion               600 none
run MC_hunt_guard_exhaustion_free          600 none
run MC_hunt_exit_exhaustion                600 none
run MC_noid                                600 none
run MC_noid_late                           600 none
run MC_hunt_id_stale                       600 none
run MC_hunt_id_shared                      600 none
run MC_hunt_id_apart                       600 none
run MC_hunt_id_words                       600 NoIdMissed
run MC_hunt_guard_exit                     600 none
run MC_hunt_guard_exit_retire              600 none
run MC_hunt_guard_exit_late                600 none
run MC_hunt_exit_noid_late                 600 none
run MC_hunt_exit_forgotten                 600 none
run MC_hunt_exit_forgotten_free            600 none
run MC_owed_exit                           600 none
run MC_owed_exit_beside                    600 none
# The same with every interleaving: the reduction the others use (MC.tla, Private) hides nothing.
every MC_hunt_exit                         600 none
every MC_hunt_guard_exhaustion_free        600 none
every MC_hunt_exit_exhaustion              600 none
every MC_noid                              600 none
every MC_hunt_id_stale                     600 none
every MC_hunt_exit_noid_late               600 none
# Random walks.
run MC_sim_handover                        240 walks -simulate -depth 400
run MC_sim                                 240 walks -simulate -depth 1200
run MC_sim_noid                            240 walks -simulate -depth 1200
# What the code did before each fix (../confirmed-bugs.md).
run MC_seeded_pin_count_kept               600 GuardImpliesActive
run MC_seeded_pin_count_kept_free          600 NoFreeUnderGuard
run MC_seeded_exit_ends_section            600 GuardImpliesActive
run MC_seeded_exit_ends_section_free       600 NoFreeUnderGuard
run MC_seeded_exit_ends_section_late       600 PostExitGuardActive
run MC_seeded_exit_ends_section_late_free  600 NoFreeUnderPostExitGuard
run MC_seeded_retire_claim_panics          600 OnlyPinPanics
run MC_seeded_flush_claim_panics           600 FlushEmpties
run MC_seeded_exit_claim_panics            600 NoAbort
run MC_seeded_one_pass_claim               600 NoPanic
run MC_seeded_exit_stays_owed              600 NoLoss
run MC_seeded_exit_drops_kept              600 SlotOwnerOnly
run MC_seeded_exit_drops_kept_id           600 IdBack
run MC_seeded_exit_drops_kept_free         600 NoFreeUnderGuard
run MC_seeded_exit_inside                  600 ExitOutside
run MC_seeded_exit_inside_id               600 AdvanceHasId
# What the steps that fix them could do wrong.
run MC_seeded_noid_exit_skips              600 NoLoss
run MC_seeded_noid_frees                   600 NoFreeUnderGuard
run MC_seeded_noid_stale_birth             600 BirthFollows
run MC_seeded_noid_birth_ahead             600 BirthNotAhead
run MC_seeded_owed_exit_forgotten          600 OwesNothing
# A defect of a retire, and those of the first use.
run MC_seeded_insert_uncounted             600 FreedOnce
run MC_seeded_table_store                  600 TableOne
run MC_seeded_page_store                   600 PageWholeWhenPublished
run MC_seeded_no_zero                      600 PageWholeWhenPublished
run MC_seeded_short_page                   600 PageWholeWhenPublished
run MC_seeded_id_before_page               600 PageBeforeId
run MC_seeded_claim_stale                  600 IdUnique
run MC_seeded_fresh_store                  600 IdUnique
