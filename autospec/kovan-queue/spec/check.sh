#!/usr/bin/env bash
# check.sh [workers] [pattern]: every configuration under TLC, one after the other, and one
# line a configuration in $OUT/RESULTS.txt: what TLC found, what the configuration is
# expected to find (EXPECTED below), and how much it searched. With a pattern (a prefix
# such as SQ_ or a whole name): only those, their lines replaced in RESULTS.txt. Takes the
# environment of run.sh. A search stopped by its time limit is reported as not finished,
# never as a pass.
set -u
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}; mkdir -p "$out"
workers=${1:-4}; pattern=${2:-}
results=$out/RESULTS.txt; [ -n "$pattern" ] || : > "$results"; touch "$results"
run() { # configuration seconds expected
  local name=$1 cap=$2 expect=$3 outcome states found verdict
  case $name in "$pattern"*) ;; *) return ;; esac
  local t0=$SECONDS log=$out/$1.log
  "$here/run.sh" "$name" "$workers" "$cap" > /dev/null
  found=$(grep -o 'Invariant [A-Za-z]* is violated' "$log" | head -1 | awk '{print $2}')
  states=$(grep -o '[0-9,]* distinct states found' "$log" | tail -1)
  if [ -n "$found" ]; then outcome="violated $found"
  elif grep -qE 'Temporal propert(y [A-Za-z]+ was|ies were) violated' "$log"; then outcome="violated progress"
  elif grep -q 'Deadlock reached' "$log"; then outcome="deadlock"
  elif grep -q '^Error: ' "$log"; then outcome="TLC error: $(grep -m1 '^Error: ' "$log" | cut -c1-120)"
  elif grep -q 'Model checking completed. No error has been found' "$log"; then outcome="no violation, search complete"
  else outcome="no violation found, search NOT finished (stopped at ${cap}s)"; fi
  verdict=UNEXPECTED
  case "$expect:$outcome" in
    none:no\ violation,\ search\ complete) verdict=as-expected ;;
    none:no\ violation\ found*) verdict=unfinished ;;
    *) [ "$outcome" = "violated $expect" ] && verdict=as-expected ;;
  esac
  sed -i "/^$name /d" "$results"
  printf '%-30s %-12s %s; expected %s; %s; %ss\n' "$name" "$verdict" "$outcome" "$expect" "${states:-no count}" "$((SECONDS - t0))" | tee -a "$results"
}
# EXPECTED: none = the invariants hold (with *_live*: every operation comes to its end);
# a name = the invariant that a candidate defect of ../defect-ledger.json (*_hunt_*) or a
# defect planted in the model (*_seeded_*) has to violate; progress = the same for the
# progress property.
# ArrayQueue
run AQ_cap1                       600 none
run AQ_cap2                       600 none
run AQ_cap4                       600 none
run AQ_four                       600 none
run AQ_weak                       600 none
run AQ_is_empty                   600 none
run AQ_fixed_is_full              600 none
run AQ_live                       600 none
run AQ_hunt_is_full               600 IsFullTruthful
run AQ_seeded_old_lap             600 NeverOverFull
run AQ_seeded_full_no_recheck     600 FullTruthful
run AQ_seeded_empty_no_recheck    600 EmptyTruthful
run AQ_seeded_tail_store          600 SlotExclusive
run AQ_seeded_head_store          600 SlotExclusive
run AQ_seeded_stamp_first         600 SlotExclusive
run AQ_seeded_stamp_first_value   600 ValueOfPosition
run AQ_seeded_free_first          600 SlotExclusive
run AQ_seeded_free_first_lost     600 NothingLost
run AQ_seeded_no_jump             600 PositionsInOrder
run AQ_seeded_is_empty_order      600 IsEmptyTruthful
run AQ_seeded_drop_one            600 DropTakesAll
run AQ_seeded_live                600 progress
# SegQueue
run SQ_two                        600 none
run SQ_push2                      600 none
run SQ_pop2                       600 none
run SQ_k2                         600 none
run SQ_try                        600 none
run SQ_ask                        600 none
run SQ_wrap                       600 none
run SQ_four                       600 none
run SQ_both                       600 none
run SQ_k2_end                     600 none
run SQ_try2                       600 none
run SQ_live                       600 none
run SQ_live_pop                   600 none
run SQ_seeded_walk_unchecked      600 NoFreedAccess
run SQ_seeded_head_first          600 EndsLinked
run SQ_seeded_head_first_order    600 TailNotBehindHead
run SQ_seeded_retire_all          600 RetiredOnce
run SQ_seeded_retire_early        600 RetiredUnreachable
run SQ_seeded_no_swap             600 NothingLost
run SQ_seeded_no_swap_freed       600 FreedHoldsNothing
run SQ_seeded_claim_first         600 FreedHoldsNothing
run SQ_seeded_tail_store          600 PushOrder
run SQ_seeded_word_zero           600 CellOnce
run SQ_seeded_link_store          600 NothingLost
run SQ_seeded_empty_early         600 EmptyTruthful
run SQ_seeded_empty_early_ask     600 IsEmptyTruthful
run SQ_seeded_busy_blind          600 BusyTruthful
run SQ_seeded_len_index           600 LenExact
run SQ_seeded_claim_again         600 TailIndexBound
run SQ_seeded_drop_from_tail      600 DropTakesAll
run SQ_seeded_word_first          600 SuccessorThere
run SQ_seeded_live                600 progress
# Disruptor
run DR_single_spin                600 none
run DR_single_block               600 none
run DR_multi_spin                 600 none
run DR_multi_block                600 none
run DR_size1                      600 none
run DR_size4                      600 none
run DR_chain_spin                 600 none
run DR_chain_last_gates           600 none
run DR_chain_multi                600 none
run DR_fixed_chain_block          600 none
run DR_fixed_handler_panic        600 none
run DR_fixed_no_gate              600 none
run DR_fixed_handler_panic_multi  600 none
run DR_fixed_handler_panic_stop   600 none
run DR_fixed_handler_panic_stop_multi 600 none
run DR_fixed_handler_panic_stop_chain 600 none
run DR_fixed_claim_panic_single   600 none
run DR_fixed_claim_panic_multi    600 none
run DR_fixed_alert_multi          600 none
run DR_fixed_over_answer          600 none
run DR_fixed_over_answer_chain    600 none
run DR_fixed_block_sleeps         600 none
run DR_fixed_all                  600 none
run DR_fixed_all_chain            600 none
run DR_live_single_spin           600 none
run DR_live_single_block          600 none
run DR_live_multi_block           600 none
run DR_live_multi_spin            600 none
run DR_live_fixed_chain           600 none
run DR_live_fixed_sleeps          600 none
run DR_live_fixed_handler_panic_stop 600 none
run DR_live_fixed_all             600 none
run DR_hunt_chain_block           600 NoLostWakeup
run DR_hunt_chain_alert           600 AllHandledAtDrop
run DR_hunt_handler_panic         600 NoDeadGate
run DR_hunt_no_gate               600 NoSlotRace
run DR_hunt_skip_dead_alone       600 NoSlotRace
run DR_hunt_skip_dead_last_gate   600 NoSlotRace
run DR_hunt_claim_panic_single    600 OnlyPublished
run DR_hunt_claim_panic_multi     600 AlertStops
run DR_hunt_alert_multi           600 AlertStops
run DR_hunt_over_answer           600 NoSlotRace
run DR_hunt_over_answer_chain     600 NoSlotRace
run DR_hunt_block_spins           600 BlockingSleeps
run DR_hunt_live_handler_panic    600 progress
run DR_hunt_live_skip_dead_chain  600 progress
run DR_hunt_live_claim_panic      600 progress
run DR_hunt_live_alert            600 progress
run DR_hunt_live_chain_block      600 progress
run DR_seeded_publish_first       600 NoSlotRace
run DR_seeded_publish_first_event 600 EventIntact
run DR_seeded_no_gate             600 GateHolds
run DR_seeded_gate_late           600 NoSlotRace
run DR_seeded_seq_first           600 NoSlotRace
run DR_seeded_multi_unchecked     600 OnlyPublished
run DR_seeded_avail_flag          600 OnlyPublished
run DR_seeded_skip_batch          600 InOrderOnce
run DR_seeded_signal_no_lock      600 NoLostWakeup
run DR_seeded_alert_no_signal     600 NoLostWakeup
run DR_seeded_alert_drops         600 AllHandledAtDrop
run DR_seeded_behind_ring         600 StageOrder
