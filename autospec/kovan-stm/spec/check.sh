#!/usr/bin/env bash
# check.sh [workers]: every configuration of MC.tla and of weak.tla under TLC, one after the
# other, and one line a configuration in $OUT/RESULTS.txt: what TLC found, what the
# configuration is expected to find (EXPECTED below), and how much it searched. Takes the
# environment of run.sh. A search stopped by its time limit is reported as not finished,
# never as a pass. ONLY=<pattern>: only the configurations whose name matches.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; mkdir -p "$out"
workers=${1:-4}
results=$out/RESULTS.txt; : > "$results"
run() { # configuration seconds expected [more TLC arguments]
  local name=$1 cap=$2 expect=$3; shift 3
  [[ $name =~ ${ONLY:-.} ]] || return 0
  local t0=$SECONDS module=MC
  case $name in weak*) module=weak ;; esac
  MODULE=$module "$here/run.sh" "$name" "$workers" "$cap" "$@" > /dev/null
  local log=$out/$name.log found states outcome
  found=$(grep -oE 'Invariant [A-Za-z]* is violated|property [A-Za-z]* was violated' "$log" | head -1 | awk '{print $2}')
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
  printf '%-34s %-12s %s; expected %s; %s; %ss\n' "$name" "$verdict" "$outcome" "$expect" "${states:-no count}" "$((SECONDS - t0))" | tee -a "$results"
}
# EXPECTED: none = the invariants or the property hold; walks = random walks, stopped by the
# time limit; a name = what has to be violated: by a defect of the ledger
# (../defect-ledger.json, the MC_hunt_* configurations), at a limit of the progress guarantee
# (MC_live_cross, MC_live_starved_reader), by a defect planted in the model (MC_seeded_*), by
# an ordering weakened (weak_needs_*), or by the order of a comment's proposal
# (weak_clock_late).
run MC_hunt_dtor_in_commit         600 NoSelfDeadlock
run MC_hunt_dtor_in_commit_live    600 Terminates
run MC_hunt_dtor_panic             600 LockOwned
run MC_hunt_engines_update         600 NoLostUpdate
run MC_hunt_engines_snapshot       600 Serializable
run MC_hunt_engines_stuck          600 AbortHasCause
run MC_hunt_nested                 600 NoSelfDoom
run MC_hunt_nested_live            600 Terminates
run MC_live_cross                  600 Terminates
run MC_live_starved_reader         600 Terminates
run MC_seeded_no_rv_check          600 SnapshotAtRv
run MC_seeded_no_post_check        600 Opaque
run MC_seeded_reread_unvalidated   600 Opaque
run MC_seeded_publish_first        600 Opaque
run MC_seeded_early_clock          600 Opaque
run MC_seeded_skip_validation      600 Serializable
run MC_seeded_commit_at_wv         600 CommitAtWv
run MC_seeded_no_lock_check        600 NoLostUpdate
run MC_seeded_blind_lock           600 LockOwned
run MC_seeded_keep_locks           600 LockOwned
run MC_seeded_keep_locks_live      600 Terminates
run MC_seeded_clock_stuck          600 VersionsGrow
run MC_seeded_late_abort           600 AbortNoTrace
run MC_seeded_retire_linked        600 LoadsLiveNode
run MC_seeded_retire_twice         600 RetiredOnce
run MC_seeded_hooks_first          600 HooksRight
run MC_seeded_rollback_too         600 HooksRight
run MC_seeded_stale_rv             600 AbortHasCause
run MC_seeded_inner_counts         600 TypeOK
run MC_live_update                 600 none
run MC_live_transfer               600 none
run MC_live_onesided               600 none
run MC_live_ring                   600 none
run MC_rest_dtor_in_commit         600 none
run MC_rest_dtor_panic             600 none
run MC_rest_engines                600 none
run MC_rest_nested                 600 none
run MC_repair_retire_last_live     600 none
run MC_repair_retire_last_panic    600 none
run MC_repair_retire_last          600 none
run MC_nested_apart                600 none
run MC_swallow                     600 none
run MC_reread                      600 none
run MC_vars3                       600 none
run MC_unreduced                   600 none
run MC_three                       600 none
run MC_three_vars3                 600 none
run MC_two_each                    600 none
run MC                             600 none
run MC_info_clock_after_validation 600 none
run weak                           600 none
run weak_two                       600 none
run weak_tell                      600 none
run weak_observers                 600 none
run weak_clock_late                600 Serializable
run weak_clock_late_fence          600 none
run weak_needs_begin               600 Opaque
run weak_needs_load_word           600 NoLostUpdate
run weak_needs_load_ptr            600 Opaque
run weak_needs_clock_acquire       600 Serializable
run weak_needs_clock_release       600 Serializable
run weak_needs_swap_release        600 NodesKnown
run weak_needs_unlock              600 Opaque
run weak_needs_lock_or_swap        600 NodesKnown
run weak_info_relaxed              600 none
run MC_sim                         240 walks -simulate -depth 800
run MC_sim_inner                   240 walks -simulate -depth 1200
