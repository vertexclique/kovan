# Brief coverage

Where each entry of `../modeling-brief.md` shows up in the models. The "enabled in" columns are
read from the configuration files, not from memory.

Three models that do not touch each other: `array_queue.tla` (configurations `AQ_*`, bounded by
`MC_array.tla`), `seg_queue.tla` (`SQ_*`, `MC_seg.tla`), `disruptor.tla` (`DR_*`,
`MC_disruptor.tla`). The names say what a configuration is for:

- `*_hunt_*`: a finding. It has to violate the invariant or property that `check.sh` names.
- `*_fixed_*`: the same case with the suggested fix switched on in the model. It has to pass.
- `*_seeded_*`: a defect planted in the model, to see that the check can fail. It has to violate.
- `*_live*`: progress, under fairness, without symmetry.
- The others: the code as it is. They have to pass.

"Checked" below means every configuration of the model that is not `hunt` or `seeded`.

## Scenarios (brief, section 2)

| Scenario | Configurations | Notes |
|---|---|---|
| 1. A slot of `ArrayQueue` taken for the wrong lap | `AQ_cap1`, `AQ_cap2`, `AQ_cap4`, `AQ_four`, `AQ_weak`, `AQ_is_empty`; `AQ_hunt_is_full` (D-1), `AQ_fixed_is_full`; `AQ_live` | Each crosses the wrap of the positions. The drop's drain runs at the end of each. |
| 2. A segment handed over, passed and retired while others walk | `SQ_two`, `SQ_pop2`, `SQ_push2`, `SQ_both`, `SQ_four`, `SQ_k2`, `SQ_k2_end`, `SQ_try`, `SQ_try2`, `SQ_ask`, `SQ_wrap` | Segments of one cell (the first cell of a new segment is always taken by the push that links it, so each full segment is a hand-over) and of two. `SQ_k2_end` starts at the last cell of a segment. `SQ_wrap` crosses the wrap of the segment ids. Freed segments are used again. |
| 3. What `SegQueue` answers | the same; `try_pop` in `SQ_try` and `SQ_try2`; `is_empty` and `len` in `SQ_ask` | |
| 4. One slot of the ring, one writer | `DR_single_spin`, `DR_single_block`, `DR_multi_spin`, `DR_multi_block`, `DR_size1`, `DR_size4`, `DR_chain_spin`, `DR_chain_last_gates`, `DR_chain_multi`; `DR_hunt_over_answer`, `DR_hunt_over_answer_chain` (D-7), `DR_hunt_no_gate` (D-11), `DR_fixed_over_answer`, `DR_fixed_over_answer_chain`, `DR_fixed_no_gate` | |
| 5. A thread that waits for something nobody will do | `DR_hunt_handler_panic` (D-2), `DR_hunt_claim_panic_single`, `DR_hunt_claim_panic_multi` (D-3), `DR_hunt_alert_multi` (D-4), `DR_hunt_chain_block` (D-5), `DR_hunt_chain_alert`, `DR_hunt_block_spins` (D-9), each with its `DR_fixed_*`, except `DR_hunt_chain_alert`; `DR_live_*`, `DR_hunt_live_*` | Each finding that stops a thread has a configuration for the state and one for the consequence, a call that never returns (`DR_hunt_live_*`). |
| 6. Sizes, start and drop at the edge | none | Sequential facts (D-6, D-8, D-10). They are confirmed by reproduction only, as the brief says. |

## Invariants (brief, section 5)

### `array_queue.tla`

| Invariant | Enabled in | Shown to fail by |
|---|---|---|
| TypeOK | checked, `AQ_hunt_is_full`, `AQ_seeded_live` | no check of its own |
| SlotExclusive | checked, `AQ_hunt_is_full` | `AQ_seeded_tail_store`, `AQ_seeded_head_store`, `AQ_seeded_stamp_first`, `AQ_seeded_free_first` |
| ValueOfPosition | checked, `AQ_hunt_is_full` | `AQ_seeded_stamp_first_value` |
| NeverOverFull | checked, `AQ_hunt_is_full` | `AQ_seeded_old_lap` |
| PositionsInOrder (added) | checked, `AQ_hunt_is_full` | `AQ_seeded_no_jump` |
| NothingLost | checked, `AQ_hunt_is_full` | `AQ_seeded_free_first_lost` |
| EmptyTruthful | checked, `AQ_hunt_is_full` | `AQ_seeded_empty_no_recheck` |
| FullTruthful | checked, `AQ_hunt_is_full` | `AQ_seeded_full_no_recheck` |
| IsEmptyTruthful | checked, `AQ_hunt_is_full` | `AQ_seeded_is_empty_order` |
| IsFullTruthful | checked (only `AQ_fixed_is_full` calls `is_full`), `AQ_hunt_is_full` | `AQ_hunt_is_full` (D-1) |
| DropTakesAll (added) | checked, `AQ_hunt_is_full` | `AQ_seeded_drop_one` |
| OpsFinish (property) | `AQ_live` | `AQ_seeded_live` |

FIFO per producer, which the task names, follows from two of them: `PositionsInOrder` (the n-th
claim gets the n-th position, and a producer's claims are in its order) and `ValueOfPosition`
(the pop of that position gets that push's value).

### `seg_queue.tla`

| Invariant | Enabled in | Shown to fail by |
|---|---|---|
| TypeOK | checked, `SQ_seeded_live` | no check of its own |
| NoFreedAccess | checked | `SQ_seeded_walk_unchecked` |
| EndsLinked (added) | checked | `SQ_seeded_head_first` |
| RetiredOnce | checked | `SQ_seeded_retire_all` |
| RetiredUnreachable | checked | `SQ_seeded_retire_early` |
| FreedHoldsNothing | checked | `SQ_seeded_claim_first`, `SQ_seeded_no_swap_freed` |
| SuccessorThere (added) | checked | `SQ_seeded_word_first` |
| PushOrder | checked | `SQ_seeded_tail_store` |
| CellOnce | checked | `SQ_seeded_word_zero` |
| NothingLost | checked | `SQ_seeded_link_store`, `SQ_seeded_no_swap` |
| EmptyTruthful | checked | `SQ_seeded_empty_early` |
| BusyTruthful | checked | `SQ_seeded_busy_blind` |
| IsEmptyTruthful | checked | `SQ_seeded_empty_early_ask` |
| LenExact (added: at rest) | checked | `SQ_seeded_len_index` |
| TailIndexBound | checked | `SQ_seeded_claim_again` |
| TailNotBehindHead | checked | `SQ_seeded_head_first_order` |
| DropTakesAll (added) | checked | `SQ_seeded_drop_from_tail` |
| OpsFinish (property) | `SQ_live`, `SQ_live_pop` | `SQ_seeded_live` |

### `disruptor.tla`

| Invariant | Enabled in | Shown to fail by |
|---|---|---|
| TypeOK | checked, every `DR_hunt_*` | no check of its own |
| NoSlotRace | checked, `hunt_chain_block`, `hunt_chain_alert`, `hunt_handler_panic`, `hunt_over_answer`, `hunt_over_answer_chain`, `hunt_no_gate`, `hunt_skip_dead_alone`, `hunt_skip_dead_last_gate` | `DR_seeded_publish_first`, `DR_seeded_gate_late`, `DR_seeded_seq_first`; `DR_hunt_over_answer` (D-7), `DR_hunt_no_gate` (D-11) |
| EventIntact | checked, `hunt_chain_block`, `hunt_chain_alert`, `hunt_handler_panic` | `DR_seeded_publish_first_event` |
| OnlyPublished | checked, the same three, `hunt_claim_panic_single` | `DR_seeded_multi_unchecked`, `DR_seeded_avail_flag`; `DR_hunt_claim_panic_single` (D-3) |
| InOrderOnce | checked, the same three | `DR_seeded_skip_batch` |
| StageOrder (added) | checked, the same three; says something only in a chain | `DR_seeded_behind_ring` |
| GateHolds | checked, the same three | `DR_seeded_no_gate` |
| AllHandledAtDrop | checked, the same three | `DR_seeded_alert_drops`; `DR_hunt_chain_alert` |
| NoLostWakeup | checked, the same three | `DR_seeded_signal_no_lock`, `DR_seeded_alert_no_signal`; `DR_hunt_chain_block` (D-5) |
| NoDeadGate | checked, the same three | `DR_hunt_handler_panic` (D-2) |
| AlertStops | checked, the same three, `hunt_alert_multi`, `hunt_claim_panic_multi` | `DR_hunt_alert_multi` (D-4), `DR_hunt_claim_panic_multi` (D-3) |
| BlockingSleeps | `DR_single_block`, `DR_fixed_block_sleeps`, `hunt_block_spins` | `DR_hunt_block_spins` (D-9) |
| AllDone (property) | the eight `DR_live_*` | the five `DR_hunt_live_*` |

A `hunt` configuration lists the invariants its finding does not break beside the one it does, as
far as the finding leaves them meaningful. TLC stops at the first violation, so what a `hunt`
shows is the violation, not that the others hold.

The trace configurations (`Trace_array.cfg`, `Trace_seg.cfg`, `Trace_disruptor.cfg`) check the
same safety invariants on every state of a validated trace. A recorded run of a finding does break
some; its scenario names them (`breaks`), and the check refuses a trace that breaks any other.

## Model-checkable questions (brief, section 6.1)

| Question | Expected | Configuration | Reachable in it |
|---|---|---|---|
| MC-1: `is_full` true though the queue never was full | violation (D-1) | `AQ_hunt_is_full` | yes: two threads push and pop between its two loads |
| MC-2: one owner a slot, true answers, capacities 1, 2 and 4, across the wrap | holds | `AQ_cap1`, `AQ_cap2`, `AQ_cap4`, `AQ_four`, `AQ_weak`, `AQ_is_empty` | yes: the first position is one lap before the wrap, and every run passes it |
| MC-3: a walk reaches a segment kovan's contract no longer protects | holds | every checked `SQ_*` | yes: a retired segment may be freed at any step once no guard could reach it; `SQ_seeded_walk_unchecked` shows that the walk without its look at the head pointer does reach one |
| MC-4: a value lost, returned twice, out of order, or left in a retired segment | holds | every checked `SQ_*` | yes: pops claim cells that are not written yet (`PopTake` of an empty cell) and segments are retired and freed in every configuration |
| MC-5: a handler's panic leaves a producer waiting for good | violation (D-2) | `DR_hunt_handler_panic`, `DR_hunt_live_handler_panic`; with a fix that stops the producers `DR_fixed_handler_panic_stop`, `_stop_multi`, `_stop_chain`, `DR_live_fixed_handler_panic_stop`; with one that goes on without the consumer `DR_fixed_handler_panic`, `_multi` | yes: `HandlerPanics` at any event |
| MC-6: a claim given up before its publish reaches a handler, or keeps an alerted consumer from stopping | violation (D-3, D-4) | `DR_hunt_claim_panic_single`, `DR_hunt_claim_panic_multi`, `DR_hunt_alert_multi`, `DR_hunt_live_claim_panic`, `DR_hunt_live_alert` | yes: `LoadList` may panic, `Abandon` gives a raw claim up |
| MC-7: a consumer of the blocking strategy sleeps though its event is there | holds behind the producer; violation behind another consumer (D-5) | `DR_single_block`, `DR_multi_block`, `DR_live_single_block`, `DR_live_multi_block`; `DR_hunt_chain_block`, `DR_hunt_live_chain_block` | yes: the condition is read under the lock, the publish is not made under it, wakeups may be spurious |
| MC-8: a slot is read while it is written | holds with the crate's strategies; violation with one that answers too much (D-7) | every checked `DR_*`; `DR_hunt_over_answer`, `DR_hunt_over_answer_chain`; with the fix `DR_fixed_over_answer`, `DR_fixed_over_answer_chain` | yes: the write of a slot and the handling of an event are steps of their own |
| MC-9: the blocking strategy answers with nothing to handle | holds with one producer; violation with many (D-9) | `DR_single_block`; `DR_hunt_block_spins`; with the fix `DR_fixed_block_sleeps` | yes: a slot is claimed and not published between two steps |
| MC-10 (added): two producers are given one slot, or one that a consumer still reads, because no consumer gates | violation without a consumer (D-11); holds as long as an ended consumer still gates (D-2), not once the gate leaves it out | `DR_hunt_no_gate`, `DR_hunt_skip_dead_alone`, `DR_hunt_skip_dead_last_gate`; with the fix `DR_fixed_no_gate`, `DR_fixed_handler_panic_multi` | yes: a producer may stop at any step between its claim and its publish while the other goes on |

## Checks of the checks

A passing invariant says something only if it can fail. Each `seeded` configuration plants one
defect in the model and lists only the invariant that has to catch it.

| Configuration | Defect planted | Has to violate |
|---|---|---|
| `AQ_seeded_old_lap` | the lap of one capacity that the code had before | NeverOverFull |
| `AQ_seeded_full_no_recheck` | a push answers "full" from the stamp alone | FullTruthful |
| `AQ_seeded_empty_no_recheck` | a pop answers "empty" from the stamp alone | EmptyTruthful |
| `AQ_seeded_tail_store`, `AQ_seeded_head_store` | the tail (the head) is claimed by a plain store | SlotExclusive |
| `AQ_seeded_stamp_first`, `AQ_seeded_stamp_first_value` | a push stores the stamp before the value | SlotExclusive; ValueOfPosition |
| `AQ_seeded_free_first`, `AQ_seeded_free_first_lost` | a pop frees the slot before it takes the value | SlotExclusive; NothingLost |
| `AQ_seeded_no_jump` | a position goes on by one at the end of the ring | PositionsInOrder |
| `AQ_seeded_is_empty_order` | `is_empty` loads the tail before the head | IsEmptyTruthful |
| `AQ_seeded_drop_one` | the drop pops once | DropTakesAll |
| `AQ_seeded_live` | a pop frees its slot for the lap it is in | OpsFinish |
| `SQ_seeded_walk_unchecked` | a walk follows a successor without a look at the head pointer (the defect fixed in `e338638`) | NoFreedAccess |
| `SQ_seeded_head_first`, `SQ_seeded_head_first_order` | the head pointer leaves a segment before the tail pointer | EndsLinked; TailNotBehindHead |
| `SQ_seeded_retire_all` | every thread that tried to move the head pointer retires | RetiredOnce |
| `SQ_seeded_retire_early` | a segment is retired when the head word leaves it | RetiredUnreachable |
| `SQ_seeded_claim_first` | a pop claims before it walks to the cell | FreedHoldsNothing |
| `SQ_seeded_no_swap`, `SQ_seeded_no_swap_freed` | a pop leaves an empty cell it passed in play | NothingLost; FreedHoldsNothing |
| `SQ_seeded_word_first` | the tail word moves to a segment that is not linked yet | SuccessorThere |
| `SQ_seeded_word_zero` | the tail word moves to the first cell of the new segment, which is taken | CellOnce |
| `SQ_seeded_tail_store` | the tail word is stored, not compared and swapped | PushOrder |
| `SQ_seeded_link_store` | the successor is stored, not compared and swapped | NothingLost |
| `SQ_seeded_empty_early`, `SQ_seeded_empty_early_ask` | a full segment is taken for the end without a look at its successor | EmptyTruthful; IsEmptyTruthful |
| `SQ_seeded_busy_blind` | `try_pop` answers `Busy` for a cell that holds a value | BusyTruthful |
| `SQ_seeded_len_index` | `len` forgets the segments between the ends | LenExact |
| `SQ_seeded_claim_again` | a push that lost the link claims again before it moves the word | TailIndexBound |
| `SQ_seeded_drop_from_tail` | the drop starts at the tail pointer | DropTakesAll |
| `SQ_seeded_live` | a pop waits for the push whose cell it claimed | OpsFinish |
| `DR_seeded_publish_first`, `DR_seeded_publish_first_event` | the publish is made before the slot is written | NoSlotRace; EventIntact |
| `DR_seeded_no_gate` | a claim does not wait for the consumers | GateHolds |
| `DR_seeded_gate_late` | the wrap point is one sequence too far | NoSlotRace |
| `DR_seeded_seq_first` | a consumer's sequence is stored before the batch is handled | NoSlotRace |
| `DR_seeded_multi_unchecked` | the claimed cursor is taken for the published one | OnlyPublished |
| `DR_seeded_avail_flag` | the availability entry does not say which lap | OnlyPublished |
| `DR_seeded_skip_batch` | only the last event of a batch is handled | InOrderOnce |
| `DR_seeded_signal_no_lock` | the signal is given without the lock | NoLostWakeup |
| `DR_seeded_alert_no_signal` | an alert wakes nobody | NoLostWakeup |
| `DR_seeded_alert_drops` | an alert stops a consumer with events left | AllHandledAtDrop |
| `DR_seeded_behind_ring` | a second stage waits for the producers and not for the first stage | StageOrder |

Every safety invariant except the three `TypeOK` is in this table or is violated by a finding.
The deadlock check is on in every configuration: a state in which nothing can move and the run is
not over is an error.

## Changes from the brief, made while writing the models

- Added: `PositionsInOrder`, `EndsLinked`, `LenExact`, `DropTakesAll` for both queues, and
  `SuccessorThere`. The last one says that the words never leave a segment without a successor,
  so what the code does when a walk finds none (`seg_queue.rs:601`, `641`, `710`) never happens.
  No recorded run took those branches either.
- `is_empty` is checked while others work, for both answers, which the brief left to `is_full`.
- `DR_hunt_chain_alert` is not a finding of its own. Alerting every stage of a chain at once
  stops the second stage while the first is behind, with events left. The facade cannot build a
  chain, and whoever builds one can stop its stages front to back (`DR_chain_spin` does), so it is
  a remark in `../confirmed-bugs.md` under D-5.
- The suggested fixes of D-2, D-3, D-4, D-5, D-7, D-9 and D-11 are also checked together, as they
  would be in the code: `DR_fixed_all`, `DR_fixed_all_chain`, `DR_live_fixed_all`. The first version
  of `DR_fixed_all`, without a fix for D-11, violated `NoSlotRace`: that is how D-11 was found.
- `sweep.py` was added for the same reason: the configurations above were picked by hand, and none
  of them had a ring without a consumer. It searches every combination of the switches at small
  bounds, as the code is and with every suggested fix, and lists what each can violate
  (`SWEEP.txt`). It showed that D-7 also reaches the many-producer sequencer, behind another
  consumer, which the first version of the finding denied; `StageOrder`, the two
  `DR_*_over_answer_chain` and a cut at the dependent sequencer's cursor in the fix came from that.
- Three `hunt` configurations are about a suggested fix of D-2, a gate that leaves an ended consumer
  out, and not about the code: a consumer behind the ended one waits for good
  (`DR_hunt_live_skip_dead_chain`), two producers write one slot once every consumer has ended
  (`DR_hunt_skip_dead_alone`, needs the fix of D-11), and where only the last consumer of a chain
  gates, the producer writes what the one in front still reads (`DR_hunt_skip_dead_last_gate`; the
  first run of the sweep with every fix found it). The other suggested fix, a publish that
  panics instead of waiting once a consumer has ended, has none of the three; the sweep's second
  part uses it.
- An early version of `AQ_cap1` was expected to pass and violated `SlotExclusive`: with positions
  modulo 8 and six operations a thread, a push slept through a whole turn of the positions. That
  is the bound of the model, not a defect: on the real counter it takes 2^63 pushes during one
  call (2^31 where `usize` has 32 bits). `MC_array.tla` now has an `ASSUME` that keeps every
  configuration below one turn.

## Not covered

- Memory orderings: the models are sequentially consistent. `SegQueue` uses `SeqCst` for
  everything that threads share. `ArrayQueue` and the disruptor use weaker orderings, which are
  sampled under Miri (`../repro/miri.sh`) and not searched.
- A thread that sleeps through a whole turn of the positions or of the segment ids (above).
- The pins of `SegQueue` that panic when no thread ID is left (they come before any claim), an
  allocation that fails, the `recycle` feature, `len` while others work.
- The code of Scenario 6 (sizes, `start`, the pin in the drop of `SegQueue`), and
  `ProcessingSequenceBarrier::clear_alert`, which nothing in the crate calls.
- Bounds: two to four threads and at most eighteen operations a run in the queues; one to three
  producers, one to three consumers and at most eight events in the disruptor. What needs more threads or
  longer runs is not searched. The traces have up to five threads and longer runs, but they are
  samples.
