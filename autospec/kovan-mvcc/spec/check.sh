#!/usr/bin/env bash
# check.sh [workers]: every configuration of MC.tla and MC_locktable.tla under TLC, one after
# the other, and one line a configuration in $OUT/RESULTS.txt: what TLC found, what the
# configuration is expected to find (EXPECTED below), and how much it searched. Takes the
# environment of run.sh. A search stopped by its time limit is reported as not finished, never
# as a pass. ONLY=<pattern> runs the configurations whose name matches it.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; mkdir -p "$out"
workers=${1:-4}
results=$out/RESULTS.txt; : > "$results"
run() { # configuration seconds expected [more TLC arguments]
  local name=$1 cap=$2 expect=$3; shift 3
  [[ $name =~ ${ONLY:-.} ]] || return 0
  local t0=$SECONDS
  "$here/run.sh" "$name" "$workers" "$cap" "$@" > /dev/null
  local log=$out/$name.log found states outcome verdict=UNEXPECTED
  found=$(grep -oE '(Invariant|property) [A-Za-z]* (is|was) violated' "$log" | head -1 | awk '{print $2}')
  states=$(grep -o '[0-9,]* distinct states found' "$log" | tail -1)
  [ -z "$states" ] && states=$(grep -o 'Progress: [0-9,]* states checked, [0-9,]* traces generated' "$log" | tail -1)
  if [ -n "$found" ]; then outcome="violated $found"
  elif grep -q '^Error: Deadlock reached' "$log"; then outcome="violated Deadlock"
  elif grep -q 'Model checking completed. No error has been found' "$log"; then outcome="no violation, search complete"
  elif grep -q '^Error: ' "$log"; then outcome="TLC error: $(grep -m1 '^Error: ' "$log" | cut -c1-120)"
  else outcome="no violation found, search NOT finished (stopped at ${cap}s)"; fi
  case "$expect:$outcome" in
    none:no\ violation,\ search\ complete) verdict=as-expected ;;
    walks:no\ violation\ found*) verdict=as-expected ;;
    none:no\ violation\ found*) verdict=unfinished ;;
    *) [ "$outcome" = "violated $expect" ] && verdict=as-expected ;;
  esac
  printf '%-32s %-12s %s; expected %s; %s; %ss\n' "$name" "$verdict" "$outcome" "$expect" "${states:-no count}" "$((SECONDS - t0))" | tee -a "$results"
}
# EXPECTED: none = the invariants hold; walks = random walks, stopped by the time limit;
# Deadlock, or a name = what a known defect of the ledger (../defect-ledger.json, the MC_hunt_*
# configurations) or a defect planted in the model (MC_seeded_*) has to violate. MC_next_* check
# the commit planned in place of the mutex, which is not in the crate.

# --- known defects
run MC_hunt_panic_commit        600 NoOrphanLock
run MC_hunt_panic_drop          600 NoOrphanActive
run MC_hunt_panic_begin         600 NoOrphanActive
run MC_hunt_mixed               600 SerialOrder
run MC_hunt_horizon             600 HorizonKept
run MC_hunt_empty_commit        600 NoOrphanInflight
run MC_hunt_max_age             600 SnapshotRead
run MC_hunt_resolver_live       600 HalfCommitLocked
MODULE=MC_locktable run MC_hunt_relock 600 OneHolder
# --- defects planted in the model, one for each invariant at least
run MC_seeded_oracle_load_store      600 TsUnique
run MC_seeded_read_prewritten        600 NoDirtyRead
run MC_seeded_read_ignores_lock      600 SnapshotRead
run MC_seeded_no_newer_check         600 FirstCommitterWins
run MC_seeded_check_before_lock      600 NoLostUpdate
run MC_seeded_no_ssi_lock            600 SerialOrder
run MC_seeded_ssi_order              600 SerialAtCommit
run MC_seeded_secondaries_first      600 PrimaryDecides
run MC_seeded_validate_late          600 AllOrNothing
run MC_seeded_unlock_before_record   600 HalfCommitLocked
run MC_seeded_lock_get_then_insert   600 LockHeld
run MC_seeded_gc_keeps_latest_data   600 DataPresent
run MC_seeded_gc_keeps_latest_record 600 KeptAbove
run MC_seeded_begin_registers_late   600 WatermarkSound
run MC_seeded_bound_after_walk       600 WatermarkSound
run MC_seeded_cap_answers_now        600 HorizonSettled
run MC_seeded_rollback_keeps_data    600 NoOrphanData
run MC_seeded_rollback_keeps_lock    600 NoOrphanLock
run MC_seeded_undo_lock_first        600 NoOrphanData
run MC_seeded_undo_by_flag           600 HalfCommitLocked
run MC_seeded_fail_keeps_mutex       600 Deadlock
run MC_seeded_mutex_kept_live        600 Ends
run MC_seeded_resolver_never_looks   600 ResolvedWhole
run MC_seeded_resolver_by_lock       600 HalfCommitLocked
run MC_seeded_resolver_keeps_data    600 ResolvedData
MODULE=MC_locktable run MC_seeded_claim_in_two 600 OneHolder
# --- expected to hold
run MC              600 none
run MC_rivals       600 none
run MC_ser          600 none
run MC_any          600 none
run MC_steps        600 none
run MC_steps_gc     600 none
run MC_steps_external 600 none
run MC_gc           600 none
run MC_gc_rewrite   600 none
run MC_gc_fresh     600 none
run MC_gc_keys      600 none
run MC_external     600 none
run MC_standalone   600 none
run MC_no_epoch     600 none
run MC_fault        600 none
run MC_resolver     600 none
run MC_live         600 none
run MC_live_mutex   600 none
run MC_live_premise 600 NeverEnds
MODULE=MC_locktable run MC_locktable 600 none
# --- suggested fixes, in the model only
run MC_fixed_panic         600 none
run MC_fixed_panic_drop    600 none
run MC_fixed_mixed         600 none
run MC_fixed_ser           600 none
run MC_fixed_empty_commit  600 none
run MC_fixed_no_rollback_records 600 none
MODULE=MC_locktable run MC_fixed_relock 600 none
# --- the commit planned without the mutex, in the model only
run MC_one_commits         600 none
run MC_next_ser            600 none
run MC_next_mixed          600 none
run MC_next_waits          600 none
run MC_next_fault          600 none
run MC_next_gc             600 none
run MC_next_external       600 none
run MC_next_steps          600 none
run MC_next_live           600 none
run MC_next_one_commits    600 none
run MC_next_tangled        600 OneCommits
run MC_next_tangled_age    600 OneCommits
run MC_next_tangled_no_rb  600 OneCommits
run MC_next_tangled_both   600 none
run MC_next_age_waits      600 none
run MC_max_age_ser         600 none
run MC_next_max_age        600 SerialOrder
run MC_next_max_age_any    600 none
run MC_next_lists          600 none
run MC_next_lists_mixed    600 none
run MC_next_middle         600 AddsNewest
run MC_next_other_writer   600 HolderWrites
run MC_next_all_ser        600 none
run MC_next_all_mixed      600 none
run MC_next_all_commits    600 none
run MC_next_all_fault      600 none
run MC_next_all_gc         600 none
run MC_next_all_external   600 none
run MC_seeded_next_looks_early    600 SerialOrder
run MC_seeded_next_records_first  600 SerialOrder
run MC_seeded_next_passes_younger 600 SerialOrder
run MC_seeded_next_own_lock       600 OneCommits
run MC_seeded_next_no_age         600 OneCommits
run MC_seeded_next_waits_older    600 Deadlock
# --- random walks over larger bounds
run MC_sim          240 walks -simulate -depth 500
run MC_sim_external 240 walks -simulate -depth 2000
run MC_sim_fault    240 walks -simulate -depth 400
