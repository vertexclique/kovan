# Brief coverage

Where each entry of `../modeling-brief.md` shows up in the two models. The "enabled in" columns are
read from the configuration files, not from memory. How each configuration ended is in
`RESULTS.txt`.

A configuration's head comment says what it checks and what it has to find ("Expected: X violated",
else nothing). `MC_hunt_*` is a scenario of the brief, `MC_seeded_*` has one defect planted in the
model, `MC_fix_*` is the scenario of a defect with the suggested fix switched on, `MC_sim*` are random
walks. There is no `base.cfg`: `base.tla` leaves open which calls the threads make, and `MC.tla`
bounds them.

## Scenarios (brief, section 2)

| Scenario | Chained map | Hopscotch map | Notes |
|---|---|---|---|
| 1. A table replaced while writes, reads and walks run | `MC_hunt_resize`, `MC_hunt_shrink`, `MC_hunt_clear`, `MC_hunt_clone_undo`, `MC_hunt_clone_undo_two`, `MC_hunt_iter`; `MC_hunt_resize_live`, `MC_hunt_conditional_resize_live`, `MC_hunt_undo_live` | `MC_hunt_resize`, `MC_hunt_shrink`, `MC_hunt_shrink_fails`, `MC_hunt_clear`, `MC_hunt_clone_panic`; `MC_hunt_resize_live`, `MC_hunt_conditional_resize_live` | A grow, a shrink and a clear beside every kind of write and a read; a copy that panics; a shrink that does not fit. D-7 (the latch and `pin()`) is not in a model: `pin()` cannot fail in it. |
| 2. Conditional operations | `MC_hunt_conditional`, `MC_hunt_conditional_row`, `MC_hunt_conditional_absent`, `MC`, `MC_third_inserts`, `MC_third_removes`; `MC_hunt_conditional_live`, `MC_hunt_conditional_resize_live` | `MC_hunt_conditional`, `MC_hunt_conditional_absent`, `MC`; `MC_hunt_conditional_resize_live` | On a present key and on an absent one. The closure's answer is a free choice. |
| 3. What a guard protects | `MC_hunt_guard`; `MC_hunt_own_node` (D-1), its control `MC_hunt_own_node_still`, `MC_fix_own_node` | `MC_hunt_guard` | A retired node that nobody protects can be handed out again at once in every search (`Reuse`). The epoch moves in the own-node configurations and in the hopscotch `MC_hunt_guard`. |
| 4. Displacement and the lookups beside it | none: no displacement | `MC_hunt_displace`, `MC_hunt_displace_wide`, `MC_hunt_displace_two`, `MC_hunt_iter`; `MC_hunt_displace_live`; `MC_hunt_reserved`, `MC_hunt_reserved_live`, `MC_hunt_reserved_wide_live` (D-10), `MC_fix_reserved`, `MC_fix_reserved_wide_live` | D-11 is about a memory order and is checked under Miri. |
| 5. User code inside a critical section | `MC_hunt_clone_panic` (D-2), `MC_hunt_clone_undo`, `MC_hunt_clone_undo_two` | `MC_hunt_clone_panic` | Destructors that call back (D-4, D-5, D-6) are left out (brief, 3.2): reproductions only. |
| 6. Iteration during mutation | `MC_hunt_iter`, `MC_hunt_guard`, `MC_hunt_clear`, `MC` | `MC_hunt_iter`, `MC_hunt_clear_walk` (D-13), `MC_fix_clear`, `MC_fix_clear_wide`, `MC` | |
| 7. The map's size | `MC_hunt_stale_resize` (D-9), `MC_fix_stale_resize` | `MC_hunt_stale_resize` (D-9), `MC_fix_stale_resize`, `MC_hunt_equal_hashes_live` (D-8) | D-12 is arithmetic: reproduction only. |

`MC_sim` and `MC_sim_chain` (chained), `MC_sim` and `MC_sim_displace` (hopscotch) run random walks over
four or five threads with four calls each and more keys and tables than the searches have. Random walks
find violations; they do not show that there is none.

`MC_hunt_live_premise` (both) is the premise of the liveness configurations: a call can start.

`MC_hunt_endless_live` (both) shows what the liveness configurations do not promise: beside a thread that
never stops writing another key, a conditional write can lose every race and never return. It is no defect
of the maps, whose documentation promises no bound on the retries of a write.

## Invariants (brief, section 5)

"All" below stands for the configurations that check every safety invariant:

- chained, 33: `MC`, `MC_third_inserts`, `MC_third_removes`, `MC_fix_own_node`, `MC_fix_stale_resize`,
  `MC_hunt_{clear, clone_panic, clone_undo, clone_undo_two, conditional, conditional_absent,
  conditional_row, guard, iter, own_node, own_node_still, resize, shrink}`, `MC_seeded_{copy_unfrozen,
  count_stale, freeze_held, link_over_held, mark_over_held, no_check, no_cleanup, no_tail_freeze, no_undo,
  retire_early, retire_table_early, revalidate, yield_in_pass}`, `MC_sim`, `MC_sim_chain`;
- hopscotch, 26: `MC`, `MC_fix_{clear, clear_wide, reserved, stale_resize}`, `MC_hunt_{clear, clone_panic,
  conditional, conditional_absent, displace, displace_two, displace_wide, guard, iter, resize, shrink,
  shrink_fails}`, `MC_seeded_{count_late, give_old_back, leave_hood, move_unguarded, no_met,
  no_second_look, no_stamp}`, `MC_sim`, `MC_sim_displace`.

| Invariant | Model | Targets | Enabled in | Shown to fail by |
|---|---|---|---|---|
| Linearizable | both | Scenarios 1, 2, 4 | all; hopscotch also `MC_seeded_bit_after_link`, `MC_seeded_unlink_before_stamp` | chained `MC_seeded_revalidate`; hopscotch `MC_seeded_{bit_after_link, no_stamp, no_second_look, unlink_before_stamp}` |
| AbsIsContent | both | Scenarios 1, 2, 4 | all; hopscotch also `MC_seeded_copy_unheld` | chained `MC_seeded_copy_unfrozen`; hopscotch `MC_seeded_copy_unheld` |
| NoUnprotectedRead | both | Scenario 3 | all; hopscotch also `MC_seeded_retire_in_slot_read` | chained `MC_hunt_own_node` (D-1), `MC_seeded_no_check`, `MC_seeded_retire_table_early`; hopscotch `MC_seeded_retire_in_slot_read` |
| RetiredUnreachable | both | Scenario 3 | all; hopscotch also `MC_seeded_retire_in_slot` | chained `MC_seeded_retire_early`; hopscotch `MC_seeded_retire_in_slot` |
| RetiredOnce | both | Scenario 3 | all; chained also `MC_seeded_retire_both`; hopscotch also `MC_seeded_move_unguarded_retire` | chained `MC_seeded_retire_both`; hopscotch `MC_seeded_move_unguarded_retire` |
| HeldByOne | chained | Scenario 2 | all | `MC_seeded_{mark_over_held, link_over_held, freeze_held}` |
| GuardByOne | hopscotch | Scenario 2 | all | `MC_seeded_move_unguarded` |
| GuardExclusive (action property) | hopscotch | the folded steps of the model (added) | all; also `MC_seeded_{bit_after_link, move_unguarded_exclusive, no_undo, retire_in_slot, retire_in_slot_read}` | `MC_seeded_move_unguarded_exclusive` |
| BitsExact | hopscotch | Scenario 4 (added) | all | `MC_seeded_leave_hood` |
| FrozenFinal (action property) | chained | Scenario 1 | all; also `MC_seeded_link_over_frozen`, `MC_seeded_retire_both` | `MC_seeded_link_over_frozen` |
| OldFrozen | chained | Scenario 1 (added) | all but `MC_seeded_copy_unfrozen` | `MC_seeded_no_tail_freeze` |
| OldHeld | hopscotch | Scenario 1 | all | `MC_seeded_give_old_back` |
| CountExact | both | Scenarios 1, 5 | all | chained `MC_hunt_clone_panic` (D-2), `MC_seeded_count_stale`; hopscotch `MC_seeded_count_late` |
| WalkExact | both | Scenario 6 (chained: also that a value yielded is one the key held) | all | chained `MC_seeded_yield_in_pass`; hopscotch `MC_seeded_no_met` |
| WalkValues | hopscotch | Scenario 6, D-13 | `MC_hunt_clear_walk`, `MC_hunt_iter`, `MC_fix_clear`, `MC_fix_clear_wide` | `MC_hunt_clear_walk` (D-13) |
| CleanAtRest | both | Scenarios 1, 5 | all; hopscotch also `MC_seeded_no_undo` | `MC_seeded_no_undo` (both), chained `MC_seeded_no_cleanup` |
| NoWaitForReserved | hopscotch | Scenario 4, D-10 | `MC_hunt_reserved` | `MC_hunt_reserved` (D-10) |
| ResizeDirection | both | Scenario 7, D-9 | `MC_hunt_stale_resize`, `MC_fix_stale_resize` | `MC_hunt_stale_resize` (D-9) |
| Termination | both | Scenarios 1, 2 | chained `MC_hunt_{resize, conditional, conditional_resize, undo}_live`, `MC_seeded_no_undo_live`; hopscotch `MC_hunt_{resize, conditional_resize, displace, equal_hashes}_live` | chained `MC_seeded_no_undo_live`; hopscotch `MC_hunt_equal_hashes_live` (D-8) |
| OthersReturn | both | Scenarios 1, 2 (added) | `MC_hunt_endless_live` | `MC_hunt_endless_live` (both), by design |
| WritersReturn | hopscotch | Scenario 4, D-10 | `MC_hunt_reserved_live`, `MC_hunt_reserved_wide_live`, `MC_fix_reserved_wide_live` | the first two (D-10) |
| NodesSuffice | both | the model itself: no run needed more nodes than the bound | all; also `MC_hunt_stale_resize` and every `*_live` configuration but `MC_hunt_live_premise` | `MC_seeded_few_nodes` (both) |
| TypeOK | both | the model itself: the types of its variables | all; also the two that show it to fail | chained `MC_seeded_held_flag`; hopscotch `MC_seeded_count_late_type` |

The two `Trace.cfg` enable every safety invariant of the two "all" lists on every state of a validated
trace, but for the action properties `FrozenFinal` and `GuardExclusive`.

## Model-checkable questions (brief, section 6.1)

| Question | Expected | Configuration | Reachable in it |
|---|---|---|---|
| Can a write land in a table after its place in it was copied? | no | `MC_hunt_resize`, `MC_hunt_shrink`, `MC_hunt_clear` (both) | yes: the seeded `copy_unfrozen`, `no_tail_freeze`, `link_over_frozen` (chained) and `copy_unheld`, `give_old_back` (hopscotch) are caught in the same scenario |
| Can a claim that lost, or met a resize, answer with its own value? | no | `MC_hunt_conditional*`, `MC_hunt_resize`, `MC` (both) | yes: `MC_seeded_revalidate` brings back the retry of 0.1.20 and is caught |
| Can a lookup miss a key that is present for its whole call? | no | `MC_hunt_displace*`, `MC_hunt_resize` | yes: the seeded `no_stamp`, `no_second_look`, `bit_after_link`, `unlink_before_stamp` are caught |
| Can a walk step to a node that was retired before it loaded the pointer? | no | `MC_hunt_guard` (both) | yes: `MC_seeded_no_check` is caught |
| Can `get_or_insert` read the node it made after it was freed? | violation (D-1) | `MC_hunt_own_node` | yes; with no epoch move (`MC_hunt_own_node_still`) no |
| Can a pointer to a node that was freed and handed out again pass a compare-exchange? | no | every search has `Reuse = TRUE` | yes: a retired node that no guard covers is free again at once |
| Does a clone that panics during the migration leave a map that works? | yes | `MC_hunt_clone_undo`, `MC_hunt_clone_undo_two`, `MC_hunt_undo_live`; hopscotch `MC_hunt_clone_panic` | yes: `MC_seeded_no_undo` (both) and `MC_seeded_no_undo_live` are caught |
| Can two moves of one entry, or a move and a remove, lose or double it? | no | `MC_hunt_displace*`, `MC_hunt_iter` | yes: the three `MC_seeded_move_unguarded*` are caught |
| Can a late grow request shrink the table? | violation (D-9) | `MC_hunt_stale_resize` (both) | yes |
| Can a walk yield an entry that a lookup before it did not find? | violation (D-13) | `MC_hunt_clear_walk` | yes |
| Does an insert wait for a closure of another home's compute? | violation (D-10) | `MC_hunt_reserved`, `MC_hunt_reserved_live`, `MC_hunt_reserved_wide_live` | yes |

## Branches of the models' steps

`branch-coverage.txt`, written by `coverage.sh`, says which branches the complete searches take. A branch is a
step's body, or what follows a THEN, an ELSE or the arrow of a CASE, when it leads to the step's next state;
those that only a planted defect leads to are left out. All are taken but the nine that end in `OutOfNodes`: a
run that has no node or table left. `NodesSuffice` holds in the same searches, so none of their runs gets there.

The first count showed a gap: no search let the undo of a panicked copy go past one bucket.
`MC_hunt_clone_undo_two` was added for it. A branch taken once says nothing about every order in which it can be
taken; that is what the scenarios above are for.

## The suggested fixes

Four suggested fixes can be stated in the models. They are switched on by the constant `Fixed`, which is
empty in every other configuration. None was tried in the code.

| Configuration | Fix (`Fixed`) | Checks |
|---|---|---|
| chained `MC_fix_own_node` | `clone_first` (D-1, D-2): `get_or_insert` clones its answer before the link | every safety invariant, with epoch moves and panicking clones |
| chained and hopscotch `MC_fix_stale_resize` | `same_table` (D-9): a resize is skipped when the current capacity is not the one it was computed from | every safety invariant and ResizeDirection |
| hopscotch `MC_fix_clear`, `MC_fix_clear_wide` | `late_bits` (D-13): a clear takes a home's hop bits after the last slot of its neighborhood | every safety invariant and WalkValues |
| hopscotch `MC_fix_reserved`, `MC_fix_reserved_wide_live` | `skip_reserved` (D-10): a displacement passes over a reserved slot | every safety invariant; WritersReturn |

## Changes from the brief, made while writing the models

- `BitsExact`, `GuardExclusive` and `OldFrozen` were added. `GuardExclusive` checks the claim that lets the
  hopscotch model take the scan under a home guard, the copy of a table and a clear's step on a slot as
  one step each: while a home is held, only its holder changes its word and its entries.
- The walk's values became an invariant of its own in the hopscotch model (WalkValues), because D-13 breaks
  that and nothing else.
- Thread roles (`Writers`, `Others`, `Readers` in `MC.tla`) and the number of calls a thread makes bound the
  search. Every step inside a call is unbounded.
- The hopscotch neighborhood is 2 or 3 slots, the reach of a displacement 4 to 6. Tables have 1 to 4
  buckets (chained) and 2 to 8 homes (hopscotch). A resize that finds no table left (`MaxTab`) is not
  done. The traces are validated with the code's values: 32, 512 and 64 homes or more.

## Not covered

- Memory orderings: both models are sequentially consistent.
- kovan's own algorithm (its contract is used instead), and the findings on it in `../../kovan/`.
- `pin()` that panics for want of a thread ID (D-7), destructors that call back into a map (D-4 to D-6),
  variance (D-3), the capacity's arithmetic (D-12): reproductions only.
- `len`, `capacity`, `keys`, `values`, `extend`, `force_remove`, `from_iter`, the drop of a map and `into_iter`.
- A wrap of the move stamp (2^31 moves of one home's entries during one lookup).
