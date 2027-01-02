# Specular check of kovan-queue

Revision checked: `db65b61`, the base of pull request #54 (kovan 0.2.7). The crate's code is
byte for byte the same in kovan 0.2.6 (`7355dc8`). Tool: Specular 1.7.1 (checkout `9544db0b`),
TLC 2026.11.26 (rev 1138302). Crate: `kovan-queue` (`ArrayQueue`, `SegQueue`, the disruptor).
Done on 2026-12-23 and 2026-12-24.

## State in pull request #54

| Entry | State | Where |
|---|---|---|
| D-1 | fixed: `is_full` reads the tail before the head | `kovan-queue/tests/shuttle_array_queue.rs` |
| D-2 | fixed: a publish that has to wait panics once a handler has panicked, and the drop of the `Producer` passes the panic on | `kovan-queue/tests/disruptor_handler_panic.rs` |
| D-3 | fixed: a publish pins before it claims | `kovan-queue/tests/no_id.rs` |
| D-4 | fixed: an alerted consumer stops behind a sequence that is never published | `kovan-queue/tests/disruptor_shutdown.rs` |
| D-5 | fixed: the blocking strategy sleeps on the ring's cursor, then looks for the consumer in front with a yield between two looks | `kovan-queue/tests/disruptor_wait.rs` |
| D-6 | fixed: the producer is made before the first consumer is started | `kovan-queue/tests/disruptor_start_with.rs`, `kovan-queue/tests/no_id.rs` |
| D-7 | fixed: a barrier cuts the answer of a strategy that is not the crate's own at the dependent cursor, and hands it sequencers that can only be read | `kovan-queue/tests/disruptor_wait.rs` |
| D-8 | fixed: a size no power of two holds panics | `kovan-queue/tests/disruptor_sizes.rs` |
| D-9 | fixed: a barrier with nothing to hand on waits the strategy's way for the publish or an alert; the blocking strategy sleeps | `kovan-queue/tests/disruptor_wait.rs`, `kovan-queue/tests/wait_hook.rs` |
| D-10 | fixed: dropping a `SegQueue` needs no thread ID | `kovan-queue/tests/no_id.rs` |
| D-11 | fixed: with no gating sequence a claim waits for the publish of its slot's turn before | `kovan-queue/tests/disruptor_no_consumer.rs`, `kovan-queue/tests/wait_hook.rs` |

Two fixes differ from what the model's `DR_fixed_*` configurations describe. For D-2 the code
keeps no record for the whole ring: a consumer that a `Disruptor` started marks its own gating
sequence when it unwinds, and a producer that has to wait looks at the sequences it waits for.
A processor that a program runs itself through the raw types does not mark anything. For D-4
the stop is in `BatchEventProcessor::run` (an empty answer, an alerted barrier and a next
sequence that is still not published), not in the wait strategies' answer after an alert,
because the blocking strategy answers before it looks at the alert.

The reproduction tests of D-5, D-7, D-9 and D-11 (`repro/tests/test_bug5_*`, `test_bug7_*`,
`test_bug9_*`, `test_bug11_*`) pass on the fixed code: 15 tests, 2026-12-29, one run each. Of
the decisions listed below, D-7 is settled without a change to the trait: what a strategy is
handed are sequencers still, which answer its reads and panic on a claim, a publish or a new
gating sequence. For D-11 the ring is made safe, not ruled out.

The reproductions under `repro/` and the scripts beside them are the record of the confirmation
at the revision checked. At the head of this pull request an entry marked fixed no longer
reproduces: the test named in its row holds the code to the fix. Where a script builds kovan
without `std` through `default-features = false`, that was the way at the revision checked; the
std-free build is now the `no-std` feature (`default-features = false, features = ["no-std"]`).

## Result

**The queues: no defect found in push, pop and try_pop.** No element lost, duplicated or out of
order, no wrong "full" or "empty" from an operation, no segment freed while it could be reached,
nothing left behind by a drop, within the bounds below. `is_empty` of both, `SegQueue::len`
while nobody else is at work, and the progress of `SegQueue` past stopped threads hold as well.

**The disruptor: no wrong event, no race, no lost wakeup and no hang found in its ordinary
use**, that is claim, gate, write, publish, wait and shutdown with every wait strategy, one or
many producers, and one or more consumers side by side whose handlers do not panic.

**Eleven defects outside of that**, all present in 0.2.6 and all reproduced on the real code
through the public API. They are in `confirmed-bugs.md`. None is fixed at the revision checked.

| | What | Where | Needs | Reproduced |
|---|---|---|---|---|
| D-1 | `ArrayQueue::is_full` says yes for a queue that was not full at any moment of the call | `array_queue.rs:201-206` | another thread that pushes and pops | 20/20, and by schedule: 8 of all 55 |
| D-2 | After an event handler panics, `publish` never returns once the ring is full, and nobody is told of the panic | `disruptor.rs:686-710`, `:122-125`, `:212-215` | a handler that panics | 20/20 |
| D-3 | A `publish` that panics for want of a thread ID loses its claimed slot: the handlers get an event nobody wrote, or no event any more | `disruptor.rs:107-114`, `:199-204` | all 65,536 thread IDs in use, the panic caught | 20/20 |
| D-4 | With many producers, an alerted consumer never stops behind a sequence that is never published | `disruptor.rs:226-228`, `:283-290` | the raw ring, a claim given up | 20/20 |
| D-5 | With the blocking strategy, a consumer behind another consumer sleeps on with its event ready; with the ring full the pipeline stands still for good | `disruptor.rs:390-402`, `:701` | consumers in a chain, wired by hand | 20/20 |
| D-6 | A `start` that panics half way leaves the consumers it already started running for good | `disruptor.rs:839-863` | a refused thread, or no thread ID | 20/20 |
| D-7 | A wait strategy written in safe code can make a handler read an event while it is written | `disruptor.rs:149-151`, `:450-462` | a strategy of one's own that answers too much | 20/20, and Miri |
| D-8 | A size above half the address space makes a ring, or an array queue, without slots | `disruptor.rs:87-89`, `array_queue.rs:73` | such a size, a release build | 20/20 |
| D-9 | With many producers, the blocking strategy uses a whole processor while an event is written | `disruptor.rs:226-228`, `:390-391` | many producers, a slow publish | 20/20 |
| D-10 | Dropping a `SegQueue` on a thread that gets no thread ID panics and leaks its values | `seg_queue.rs:951` | all 65,536 thread IDs in use | 20/20 |
| D-11 | With many producers and no consumer registered, two producers are given the same slot and write it at once | `disruptor.rs:199-218` | the raw ring, a producer held up for a turn of the ring | 20/20, and Miri |

The counts are runs that showed the defect, and are the same on 0.2.6, but that one of the three
tests of D-11, which needs a meeting by chance, showed it there in 19 of 20. The controls passed
in every run (`repro/results/tally.txt`). Severity and likelihood: `.bug-severity.md`. The model
checker reaches D-1 to D-5, D-7, D-9 and D-11; D-6, D-8 and D-10 are about code that is not in
the models. D-1 and D-2 are F-2 and F-3 of the proof-coverage audit.

Decisions that need the maintainer:

- D-2: what a handler's panic should do to the pipeline. `confirmed-bugs.md`, entry 2, has four
  ways, what each changes for callers, and what the model says of each.
- D-7: whether a wait strategy is handed something that can only be read. That changes the
  signature of a public trait.
- D-10: whether kovan's `Atomic` gets a read that takes `&mut self` and no guard.
- D-11: whether a ring for many producers without a consumer is made safe, or ruled out in the
  documentation.

## What was checked

Three models, built from the code and not from the repository's own ones, one action for each
atomic step: `spec/array_queue.tla`, `spec/seg_queue.tla`, `spec/disruptor.tla`. 115
configurations, each with an expected outcome and a limit of 10 minutes: 53 that have to hold,
18 that have to reach a suspected defect, 44 with a defect planted in the model. All 115 came
out as expected, each search that found nothing was complete, and together they took 25 minutes
with 4 workers (`spec/RESULTS.txt`). Which invariant is checked where: `spec/brief-coverage.md`.

### ArrayQueue: holds

Checked in every state: a slot belongs to one thread at a time (`SlotExclusive`) and holds the
value of the position it is read for (`ValueOfPosition`), nothing is lost (`NothingLost`), never
more elements than slots (`NeverOverFull`), positions in order (`PositionsInOrder`), an answer
of full or empty was true at some moment of the call (`FullTruthful`, `EmptyTruthful`,
`IsEmptyTruthful`), the drop takes every value (`DropTakesAll`).

| Configuration | What | Distinct states | Time |
|---|---|---|---|
| `AQ_cap1` | Capacity 1, three threads, each of them pushes and pops, six operations each; the positions cross the wrap at the first claim. | 3,313,286 | 44 s |
| `AQ_cap2` | Capacity 2, three threads, each of them pushes and pops, five operations each; the positions cross the wrap after two claims. | 4,294,720 | 58 s |
| `AQ_cap4` | Capacity 4: two threads push six values each, one pops six times; across the wrap. | 1,501,307 | 20 s |
| `AQ_four` | Capacity 2, four threads, three operations each, any of push and pop; across the wrap. | 12,198,618 | 284 s |
| `AQ_weak` | compare_exchange_weak fails although the value matches, at any time; capacity 1. | 1,251,464 | 21 s |
| `AQ_is_empty` | is_empty beside two threads that push and pop (Scenario 1): both answers are true at some moment of the call. | 84,446 | 3 s |
| `AQ_fixed_is_full` | D-1 with the suggested fix, the tail loaded before the head: both answers are true at some moment of the call. | 87,278 | 3 s |
| `AQ_live` | Progress: with every thread running, every operation and the drop come to their end. Capacity 1, three threads, three operations each. | 510,532 | 48 s |

### SegQueue: holds

Checked in every state: no access to a freed segment (`NoFreedAccess`), a segment retired once
and only when nothing reaches it (`RetiredOnce`, `RetiredUnreachable`), one push and one pop a
cell (`CellOnce`), nothing lost (`NothingLost`, `FreedHoldsNothing`), elements leave in the
order in which they were claimed (`PushOrder`), the ends stay linked and in order (`EndsLinked`,
`TailNotBehindHead`, `SuccessorThere`), the tail index stays far from its overflow
(`TailIndexBound`), truthful answers (`EmptyTruthful`, `IsEmptyTruthful`, `BusyTruthful`), `len`
exact when nobody else is at work (`LenExact`), the drop takes every value (`DropTakesAll`).

| Configuration | What | Distinct states | Time |
|---|---|---|---|
| `SQ_two` | One thread pushes two values, one pops twice; segments of one cell. | 2,300 | 1 s |
| `SQ_push2` | Two threads push two values each, one pops three times; segments of one cell. | 4,527,152 | 144 s |
| `SQ_pop2` | One thread pushes three values, two pop twice each; segments of one cell. | 666,589 | 26 s |
| `SQ_k2` | Segments of two cells: two threads push two values each, one pops three times. | 1,951,339 | 56 s |
| `SQ_try` | try_pop beside pop and push; segments of one cell. | 100,213 | 5 s |
| `SQ_ask` | is_empty and len beside pop and push; segments of one cell. | 181,317 | 8 s |
| `SQ_wrap` | Segment ids cross their wrap; segments of one cell. | 4,527,152 | 151 s |
| `SQ_four` | Two threads push, two pop twice each; segments of one cell. | 1,774,306 | 81 s |
| `SQ_both` | Two threads that push twice and pop twice each, in any order; segments of one cell. | 1,762,027 | 50 s |
| `SQ_k2_end` | Segments of two cells, the first of them used up to its last: two threads push two values each, one pops three times. | 1,753,518 | 54 s |
| `SQ_try2` | Two threads call try_pop twice each, one pushes three values; segments of one cell. | 167,430 | 9 s |
| `SQ_live` | Progress: a push thread stops for good at any step, and the operations of the others come to their end. | 42,316 | 7 s |
| `SQ_live_pop` | Progress: a pop thread stops for good at any step, and the operations of the others come to their end. | 32,923 | 7 s |

### Disruptor: holds

Checked in every state: a slot is never read while it is written (`NoSlotRace`), a handler gets
the event of its sequence (`EventIntact`), only published ones (`OnlyPublished`), each once and
in order (`InOrderOnce`), no producer passes a consumer (`GateHolds`), nobody sleeps with work
to do (`NoLostWakeup`), a consumer behind another one never overtakes it (`StageOrder`), an
alert stops a consumer (`AlertStops`) and only after every published event is handled
(`AllHandledAtDrop`), no producer waits for a consumer that has ended (`NoDeadGate`), and the
blocking strategy sleeps when there is nothing to handle (`BlockingSleeps`, one producer).

| Configuration | What | Distinct states | Time |
|---|---|---|---|
| `DR_single_spin` | One producer, three consumers side by side, busy-spin or yielding strategy, a ring of two slots, six events, then the drop. | 94,741 | 3 s |
| `DR_single_block` | One producer, three consumers, the blocking strategy with spurious wakeups, a ring of two slots, four events, then the drop. | 485,715 | 10 s |
| `DR_multi_spin` | Three producers on the many-producer sequencer, two consumers, busy-spin or yielding strategy, a ring of two slots, two events each. | 782,634 | 19 s |
| `DR_multi_block` | Two producers on the many-producer sequencer, two consumers, the blocking strategy with spurious wakeups, a ring of two slots, three events each. | 1,503,429 | 24 s |
| `DR_size1` | A ring of one slot: every publish waits for every consumer. Three producers, two events each, two consumers. | 208,267 | 6 s |
| `DR_size4` | A ring of four slots, two consumers, two producers, four events each: batches and a second lap. | 3,002,900 | 46 s |
| `DR_chain_spin` | A consumer behind another consumer (raw API), busy-spin or yielding strategy, stopped stage by stage. | 1,452 | 1 s |
| `DR_chain_last_gates` | A consumer behind another consumer (raw API), and only the one behind gates the ring; busy-spin or yielding strategy, stopped stage by stage. | 1,136 | 1 s |
| `DR_chain_multi` | A consumer behind another consumer (raw API) on the many-producer sequencer, two producers, busy-spin or yielding strategy, stopped stage by stage. | 46,239 | 2 s |
| `DR_live_single_spin` | Progress: every publish and the drop return. One producer, spinning. | 2,786 | 2 s |
| `DR_live_single_block` | Progress: every publish and the drop return. One producer, blocking. | 14,612 | 3 s |
| `DR_live_multi_block` | Progress: every publish and the drop return. Two producers, one consumer, blocking. | 26,602 | 3 s |
| `DR_live_multi_spin` | Progress: every publish and the drop return. Two producers, one consumer, spinning. | 3,131 | 3 s |

### The suggested fixes, in the model

The fixes are not in the code. A private copy with all of them, made to see that the
reproductions can serve as regression tests, passes every test of `repro/` in 20 of 20 runs and
the crate's own tests in one run (`confirmed-bugs.md`, at the top); beyond that they are
untested. In the disruptor's model each of them holds alone, and all of them together. For D-2
there are two: a publish that panics instead of waiting once a consumer has ended (`*_stop*`,
and in the configurations with every fix), and a gate that leaves an ended consumer out
(`DR_fixed_handler_panic`, `_multi`), which three of the configurations in the next table show
to be unsafe or useless for some arrangements of consumers. The fix of D-1 is `AQ_fixed_is_full`
above.

| Configuration | What | Distinct states | Time |
|---|---|---|---|
| `DR_fixed_chain_block` | D-5 with the suggested fix: the strategy sleeps on the producers' cursor and then spins on the consumer in front. | 13,147 | 2 s |
| `DR_fixed_handler_panic` | D-2 with a consumer that ended no longer counted in the gate: the producer and the other consumers go on. | 9,199 | 1 s |
| `DR_fixed_no_gate` | D-11 with a producer that, when there is no consumer to wait for, waits for the producer that had its slot one turn before. | 4,369 | 2 s |
| `DR_fixed_handler_panic_multi` | D-2 and D-11 with both suggested fixes: many producers go on after some or all of the consumers have ended. | 300,171 | 6 s |
| `DR_fixed_handler_panic_stop` | D-2 with the other suggested fix: a publish that would wait panics once a consumer has ended. | 8,754 | 1 s |
| `DR_fixed_handler_panic_stop_multi` | The same with many producers. The claim of such a publish is never published, so that the other consumers need the suggested fix of D-4 to stop. | 307,270 | 7 s |
| `DR_fixed_handler_panic_stop_chain` | The same with a consumer behind another one, only the one behind gates. AllHandledAtDrop is left out: behind a consumer that ended nobody gets the rest. | 2,068 | 0 s |
| `DR_fixed_claim_panic_single` | D-3 with the gating list loaded before the claim, one producer. | 8,873 | 2 s |
| `DR_fixed_claim_panic_multi` | D-3 with the gating list loaded before the claim, many producers. | 56,634 | 2 s |
| `DR_fixed_alert_multi` | D-4 with an alert that is answered from the published sequences: the consumer stops, with every event before the gap handled. | 7,727 | 1 s |
| `DR_fixed_over_answer` | D-7 with the answer cut at the dependent sequencer's cursor. | 409 | 1 s |
| `DR_fixed_over_answer_chain` | D-7 with the answer cut at the dependent sequencer's cursor: a consumer behind another one, many producers. | 16,901 | 2 s |
| `DR_fixed_block_sleeps` | D-9 and D-4 with a blocking strategy that waits for, and an alert that is answered from, the published sequences: it sleeps while a slot is claimed and not published, and wakes in time. | 200,332 | 4 s |
| `DR_fixed_all` | Every suggested fix at once: two producers, two consumers, the blocking strategy with spurious wakeups, handlers that panic, claims that panic. | 544,675 | 14 s |
| `DR_fixed_all_chain` | Every suggested fix at once: two producers, a consumer behind another one, the blocking strategy with spurious wakeups, claims that panic. | 203,658 | 7 s |
| `DR_live_fixed_chain` | Progress with the suggested fix of D-5: a chain with the blocking strategy. | 9,053 | 2 s |
| `DR_live_fixed_sleeps` | Progress with the suggested fix of D-9. Two producers, one consumer, blocking. | 12,062 | 3 s |
| `DR_live_fixed_handler_panic_stop` | D-2 with the fix that stops the producers, and that of D-4: every publish returns or panics, and the drop returns. | 598,973 | 61 s |
| `DR_live_fixed_all` | Progress with every suggested fix at once: a consumer behind another one, the blocking strategy, claims that panic. | 22,146 | 6 s |

### The defects, in the model

Each configuration reaches the state, or the endless run, that the defect consists of. The
counterexamples, one line a step, are in `spec/counterexamples/`.

| Configuration | What | Violates | Steps | Distinct states | Time |
|---|---|---|---|---|---|
| `AQ_hunt_is_full` | D-1: is_full beside two threads that push and pop. It loads the head before the tail, and answers "full" though the queue never was (IsFullTruthful). | `IsFullTruthful` | 18 | 4,975 | 1 s |
| `DR_hunt_chain_block` | D-5: a consumer behind another consumer, blocking strategy. It sleeps on the other's sequence, which nobody signals (NoLostWakeup). | `NoLostWakeup` | 19 | 822 | 1 s |
| `DR_hunt_chain_alert` | Every barrier of a chain alerted at once, as the facade does for consumers side by side: the second stage stops with events left when the first one is behind (AllHandledAtDrop). | `AllHandledAtDrop` | 57 | 1,835 | 2 s |
| `DR_hunt_handler_panic` | D-2: a handler panics. Its sequence keeps gating the ring and the producer waits for good (NoDeadGate). | `NoDeadGate` | 21 | 593 | 1 s |
| `DR_hunt_no_gate` | D-11: two producers on the many-producer sequencer and no gating sequence (raw API): both are given the same slot, one turn apart, and write it at once (NoSlotRace). | `NoSlotRace` | 12 | 162 | 1 s |
| `DR_hunt_skip_dead_alone` | D-2 with its suggested fix and without that of D-11, many producers: once every consumer has ended, two producers write one slot at once (NoSlotRace). | `NoSlotRace` | 33 | 62,852 | 2 s |
| `DR_hunt_skip_dead_last_gate` | D-2 with its first suggested fix, a consumer behind another one, only the one behind gates: once that one has ended, nothing keeps the producer off the slots that the one in front still reads (NoSlotRace). | `NoSlotRace` | 32 | 1,565 | 1 s |
| `DR_hunt_claim_panic_single` | D-3, one producer: the load of the gating list panics after the claim, the panic is caught, and the next publish hands the consumers a sequence nobody published (OnlyPublished). | `OnlyPublished` | 13 | 142 | 1 s |
| `DR_hunt_claim_panic_multi` | D-3, the many-producer sequencer: the claimed sequence is never published, and an alerted consumer is told for good that events are left (AlertStops). | `AlertStops` | 17 | 542 | 1 s |
| `DR_hunt_alert_multi` | D-4: a producer of the raw ring claims and never publishes; the alerted consumer is told for good that events are left (AlertStops). | `AlertStops` | 34 | 2,608 | 2 s |
| `DR_hunt_over_answer` | D-7: a strategy written by the user answers one sequence too much, one producer: a slot is read while it is written (NoSlotRace). | `NoSlotRace` | 7 | 191 | 1 s |
| `DR_hunt_over_answer_chain` | D-7, many producers: the same strategy lets a consumer behind another one overtake it. Only the one behind gates the ring, and a producer writes what the one in front reads (NoSlotRace). | `NoSlotRace` | 22 | 6,337 | 1 s |
| `DR_hunt_block_spins` | D-9: the many-producer sequencer with the blocking strategy: the strategy answers although nothing can be handled, and the consumer asks again at once (BlockingSleeps). | `BlockingSleeps` | 5 | 42 | 1 s |
| `DR_hunt_live_handler_panic` | D-2 to its end: a handler panics and the ring fills up. The property AllDone is violated: a publish never returns. | `AllDone` | 19 | 219 | 1 s |
| `DR_hunt_live_skip_dead_chain` | D-2 with its suggested fix alone, a consumer behind another one: the one in front panics and no longer gates, the one behind waits for it and does. The property AllDone is violated: a publish never returns. | `AllDone` | 24 | 1,641 | 2 s |
| `DR_hunt_live_claim_panic` | D-3 to its end, the many-producer sequencer: a sequence is claimed and never published. The property AllDone is violated: the drop, or a publish, never returns. | `AllDone` | 31 | 709 | 1 s |
| `DR_hunt_live_alert` | D-4 to its end: a producer of the raw ring gives a claimed sequence up. The property AllDone is violated: the join of the alerted consumer never returns. | `AllDone` | 25 | 319 | 1 s |
| `DR_hunt_live_chain_block` | D-5 to its end: a consumer behind another one, blocking strategy. The property AllDone is violated: a publish waits for a consumer that sleeps for good. | `AllDone` | 40 | 7,583 | 2 s |

### Every combination of the disruptor's switches

The configurations above were picked by hand. `spec/sweep.py` takes every combination of
sequencer, strategy, consumers (none, one, two, a chain; who of a chain gates; stopped at once
or in order) and one fault at a time, at small bounds, and lists every invariant that each can
violate (`spec/SWEEP.txt`). As the code is, 18 of 120 hold, and every violation is one of the
findings. With every suggested fix (the first of the two for D-2) 68 hold. The others are left
with what no fix is meant to change: in a chain, events that a later consumer no longer sees
after a handler's panic or after a shutdown that stops all at once (`AllHandledAtDrop`), and,
with one producer, an old event before the handlers after a claim that was given up
(`OnlyPublished`, `EventIntact`; the remark in entry 4).

### Checks of the checks

One defect planted in the model at a time. Every safety invariant above, and the progress
property of each queue, is violated by at least one of them (that of the disruptor by the
`DR_hunt_live_*`; `NoDeadGate`, `AlertStops`, `BlockingSleeps` and `IsFullTruthful` by the hunts
of D-2, D-4, D-9 and D-1), so none of them holds only because it cannot fail. `TypeOK`, the
ranges of the variables, is checked beside them and has no planted defect.

| Configuration | Planted | Caught by | Steps | Distinct states | Time |
|---|---|---|---|---|---|
| `AQ_seeded_old_lap` | the lap of one capacity that the code had before (+1 at every step) | `NeverOverFull` | 11 | 611 | 1 s |
| `AQ_seeded_full_no_recheck` | a push that answers "full" from the stamp alone | `FullTruthful` | 18 | 5,829 | 2 s |
| `AQ_seeded_empty_no_recheck` | a pop that answers "empty" from the stamp alone | `EmptyTruthful` | 8 | 205 | 0 s |
| `AQ_seeded_tail_store` | a claim of the tail by a plain store | `SlotExclusive` | 9 | 337 | 1 s |
| `AQ_seeded_head_store` | a claim of the head by a plain store | `SlotExclusive` | 15 | 2,531 | 2 s |
| `AQ_seeded_stamp_first` | the stamp stored before the value | `SlotExclusive` | 10 | 492 | 1 s |
| `AQ_seeded_stamp_first_value` | the stamp stored before the value | `ValueOfPosition` | 11 | 689 | 0 s |
| `AQ_seeded_free_first` | the slot freed before its value is taken | `SlotExclusive` | 20 | 10,574 | 2 s |
| `AQ_seeded_free_first_lost` | the slot freed before its value is taken | `NothingLost` | 25 | 38,602 | 2 s |
| `AQ_seeded_no_jump` | a position that goes on by one at the end of the ring | `PositionsInOrder` | 9 | 295 | 1 s |
| `AQ_seeded_is_empty_order` | is_empty loading the tail before the head | `IsEmptyTruthful` | 18 | 7,961 | 1 s |
| `AQ_seeded_drop_one` | a drop that pops once instead of until the queue is empty | `DropTakesAll` | 48 | 246,902 | 5 s |
| `AQ_seeded_live` | a pop that frees its slot for the lap it is in, not for the next | `OpsFinish` | 18 | 33,270 | 4 s |
| `SQ_seeded_walk_unchecked` | a walk that follows a successor without looking at the head pointer | `NoFreedAccess` | 64 | 1,223,291 | 39 s |
| `SQ_seeded_head_first` | a head pointer moved off a segment before the tail pointer | `EndsLinked` | 27 | 27,242 | 3 s |
| `SQ_seeded_head_first_order` | a head pointer moved off a segment before the tail pointer | `TailNotBehindHead` | 27 | 26,956 | 2 s |
| `SQ_seeded_retire_all` | a segment retired by every thread that tried to move the head pointer | `RetiredOnce` | 43 | 62,568 | 4 s |
| `SQ_seeded_retire_early` | a segment retired when the head word leaves it | `RetiredUnreachable` | 24 | 821 | 1 s |
| `SQ_seeded_no_swap` | a pop that leaves an empty cell it passed in play | `NothingLost` | 17 | 2,902 | 1 s |
| `SQ_seeded_no_swap_freed` | a pop that leaves an empty cell it passed in play | `FreedHoldsNothing` | 34 | 83,398 | 6 s |
| `SQ_seeded_claim_first` | a pop that claims with a fetch-add before it walks to the cell | `FreedHoldsNothing` | 59 | 230,524 | 11 s |
| `SQ_seeded_tail_store` | a tail word that is stored, not compared and swapped | `PushOrder` | 38 | 380,595 | 10 s |
| `SQ_seeded_word_zero` | a tail word moved to the first cell of the new segment, which is taken | `CellOnce` | 17 | 2,056 | 1 s |
| `SQ_seeded_link_store` | a successor that is stored, not compared and swapped | `NothingLost` | 21 | 5,369 | 2 s |
| `SQ_seeded_empty_early` | a full segment without a look at its successor taken for the end | `EmptyTruthful` | 22 | 647 | 1 s |
| `SQ_seeded_empty_early_ask` | a full segment without a look at its successor taken for the end | `IsEmptyTruthful` | 21 | 3,599 | 2 s |
| `SQ_seeded_busy_blind` | a try_pop that answers Busy for a cell that holds a value | `BusyTruthful` | 13 | 172 | 1 s |
| `SQ_seeded_len_index` | a len that forgets the segments between the ends | `LenExact` | 17 | 1,933 | 1 s |
| `SQ_seeded_claim_again` | a push that lost the link and claims again before it moves the word | `TailIndexBound` | 18 | 296 | 1 s |
| `SQ_seeded_drop_from_tail` | a drop that starts at the tail pointer | `DropTakesAll` | 24 | 1,280 | 1 s |
| `SQ_seeded_word_first` | a tail word moved to a segment that is not linked yet | `SuccessorThere` | 13 | 452 | 1 s |
| `SQ_seeded_live` | a pop that waits for the push whose cell it claimed | `OpsFinish` | 23 | 2,518 | 3 s |
| `DR_seeded_publish_first` | a publish made before the slot is written | `NoSlotRace` | 9 | 132 | 1 s |
| `DR_seeded_publish_first_event` | a publish made before the slot is written | `EventIntact` | 10 | 62 | 1 s |
| `DR_seeded_no_gate` | a claim that does not wait for the consumers | `GateHolds` | 14 | 217 | 1 s |
| `DR_seeded_gate_late` | a wrap point one sequence too far | `NoSlotRace` | 22 | 514 | 1 s |
| `DR_seeded_seq_first` | a consumer's sequence stored before the batch is handled | `NoSlotRace` | 26 | 905 | 1 s |
| `DR_seeded_multi_unchecked` | a many-producer barrier that takes the claimed cursor for the published one | `OnlyPublished` | 6 | 72 | 1 s |
| `DR_seeded_avail_flag` | an availability record that says "published" without saying which lap | `OnlyPublished` | 25 | 12,191 | 2 s |
| `DR_seeded_skip_batch` | a consumer that handles only the last event of a batch | `InOrderOnce` | 18 | 267 | 1 s |
| `DR_seeded_signal_no_lock` | a signal without the lock | `NoLostWakeup` | 14 | 527 | 1 s |
| `DR_seeded_alert_no_signal` | an alert that wakes nobody | `NoLostWakeup` | 60 | 15,214 | 1 s |
| `DR_seeded_alert_drops` | an alert that stops a consumer with events left | `AllHandledAtDrop` | 52 | 4,232 | 2 s |
| `DR_seeded_behind_ring` | a second stage that waits for the producers and not for the first stage | `StageOrder` | 11 | 70 | 0 s |

## Recorded runs of the real code

A private copy of the crate is instrumented at the same steps as the models (`harness/`), built
against the repository's `kovan`, and run in 29 scenarios, 3 times each. All 87 traces are
behaviours of the models: 18,955 events, every one matched (`traces/RESULTS.txt`). Coverage: all
89 actions of the models that the code has a step for occur. The events of 74 of them also
record a value, which has to be the model's; those of the other 15 (a call that starts, a lock
taken, a signal) record only that they happened (`harness/trace-coverage.md`).

Every safety invariant is checked in every state of every trace. In eight of the scenarios the
code takes the path of a finding, and the trace breaks the invariant that the finding breaks in
the model (24 of 24 traces): D-1, D-3, D-4 (two scenarios, one for its remark), D-5, D-7, D-9
and D-11. A ninth records the first half of D-2, the consumer that ends, which breaks nothing
yet. A trace that breaks an invariant its scenario does not name is refused.

A longer run of the same, checked and not kept: 12 runs of each scenario, 348 traces with 75,125
events, all of them behaviours of the models. 95 of the 96 traces of those eight scenarios break
their invariant. In the other one, of D-5, the consumer behind never had to sleep, so there was
no wake-up to lose.

Negative controls (`spec/controls.sh`): 83 copies of passing traces with one observation
changed, one event removed, two swapped, or the name of the broken invariant taken out, and 16
traces of code with a defect planted in the copy (8 defects, two runs each). All 99 are refused.

## Weak memory, sampled

In the models every load sees the last store. `repro/tests/control_with_weak_memory.rs` runs the
same operations, small, under Miri, which also returns older values wherever the code's
orderings allow it, and reports every data race: no error in 200 schedules of each test. The
same file against copies of the crate with an ordering weakened in each fails for all 14 of them
(`repro/miri.sh`, `repro/results/miri.txt`), so the sample can find such a mistake. One of these
copies has two orderings of `SegQueue` weakened, the load and the `swap` of a cell's state:
weakened alone the `swap` was not found in 100 schedules, because the load before it orders the
value too unless a pop ran out of patience.

## Limits

- **Bounds.** The complete searches hold for the sizes searched: two to four threads and at most
  eighteen operations in the queues, capacities 1, 2 and 4, segments of one or two cells (the
  code has 32); one to three producers, one to three consumers, at most eight events and rings
  of one, two and four slots in the disruptor. Nothing larger was searched, and no configuration
  was sampled instead.
- **Counters.** No thread sleeps through a whole turn of a counter during one operation: 2^63
  pushes for `ArrayQueue` (2^31 where `usize` has 32 bits), 2^43 segments for `SegQueue`. An
  early configuration with counters too short for its number of operations showed that such a
  sleep would break `ArrayQueue`, as it would any queue of this scheme.
- **Sequential consistency.** The models have one order of all steps. `SegQueue` uses `SeqCst`
  for everything that threads share. `ArrayQueue` and the disruptor use `Relaxed`, `Acquire` and
  `Release`, and `ArrayQueue` a fence: whether those are strong enough is sampled (above), not
  searched. The recorded runs are from one x86-64 machine, which hides most such mistakes.
- **kovan is taken as documented**: a guard keeps what it loaded while it was reachable, and
  what is retired is freed after every such guard is gone. The core check's findings D-1 to D-3
  (`../kovan/confirmed-bugs.md`) are breaks of that. This crate keeps every guard on the stack,
  so its D-2 and D-3 cannot start here. Its D-1 can reach it: after a caught thread-ID panic
  every later pin of that thread protects nothing, and `SegQueue`'s operations and the
  disruptor's `next` and `add_gating_sequences` rest on it.
- **Not modeled**: the pins of `SegQueue` that panic when no ID is left (they come before any
  claim, by reading), an allocation that fails, the features `recycle` and `shuttle`, how long
  the patience loop of a pop waits, `len` while others work (its answer is documented as a
  snapshot), the disruptor's sizes and `start`, consumers added while producers run, a wait
  strategy that publishes through the sequencer it is handed, `clear_alert` (nothing in the
  crate calls it).
- **In the traces only as made by the harness**: segments of two cells and starts near a wrap
  come from constructors that exist in the copy alone, five scenarios stop a thread for 150
  microseconds at one step, and two hold a claimed sequence on purpose.
- **Runs that hang leave no trace.** That `publish` never returns (D-2) and that a consumer
  never stops (D-3 with many producers, D-4) is shown by the models and by the reproductions,
  which have deadlines.
- **The sweep** checks invariants only, neither deadlock nor progress, with one fault at a time.
- **State counts of a search that stopped at a violation** differ a little from run to run,
  because four workers share it. Those of complete searches do not.
- **How they were found**: ten of the eleven were first seen in the code analysis, and the model
  checker confirmed seven of those. D-11 it found itself, when the suggested fixes were checked
  together. The sweep found that D-7 reaches rings with many producers too.

## How it was run

- By hand, following Specular's phases (code analysis, models, harness, validation,
  confirmation, classification), not through its agent pipeline.
- `kovan-queue` is not modified: the instrumentation goes into a private copy.
- `spec/persistent-findings/` is written by `specular findings`, the tool's own record of what
  was found, for a later check of the same code. The file it writes beside this one is not kept:
  it holds the path of the checkout.
- TLC, the recordings and the reproductions ran on one machine with 16 processors (AMD EPYC
  7R13, Amazon Linux 2023), beside other jobs. TLC had 4 workers.

## Run it again

```
export TLA2TOOLS=<Specular>/lib/tla2tools.jar COMMUNITY=<Specular>/lib/CommunityModules-deps.jar
cd autospec/kovan-queue/spec
./check.sh 4                                   # all configurations: 25 minutes here
./collect.sh .                                 # RESULTS.txt and counterexamples/
python3 sweep.py 4                             # SWEEP.txt: 13 minutes here
cd ../harness && ./run.sh 3                    # record 87 traces of the instrumented copy
cd ../spec && ./validate.sh ../traces/*.json   # each PASS
./controls.sh                                  # each refused
cd ../repro && ./run.sh 20                     # the defects: the tests fail, the controls pass
./run.sh 20 <a kovan 0.2.6 tree>               # the same there
./miri.sh                                      # weak memory, and the data races of D-7 and D-11
```

Java 21 or docker is needed for TLC (`run.sh` uses the image `eclipse-temurin:21-jre` when there
is no Java). `check.sh 4 SQ_` runs the configurations of one model.

## Files

| Path | What |
|---|---|
| `modeling-brief.md`, `analysis-report.md`, `defect-ledger.json` | the code analysis |
| `spec/array_queue.tla`, `spec/seg_queue.tla`, `spec/disruptor.tla` | the models; `spec/MC_*.tla`: their bounds |
| `spec/*.cfg`, `spec/check.sh`, `spec/RESULTS.txt`, `spec/counterexamples/` | the configurations, the batch, its results, the counterexamples |
| `spec/sweep.py`, `spec/SWEEP.txt` | every combination of the disruptor model's switches |
| `spec/Trace_*.tla`, `spec/trace_common.tla`, `spec/validate.sh`, `spec/controls.sh` | trace validation and its negative controls |
| `spec/brief-coverage.md`, `spec/instrumentation-spec.md` | what each configuration covers; each trace event, its line of code and what is checked |
| `harness/` | the instrumentation script, the recorder, the scenarios, what the traces cover |
| `traces/` | the 87 traces, those of planted defects in `traces/defects/`, `RESULTS.txt` |
| `repro/` | the reproductions and their controls, those with a schedule in `shuttle/`; `run.sh` and `miri.sh`, what they printed in `results/` |
| `confirmed-bugs.md`, `confirmation/D-*/` | the eleven defects in full; a note and a machine-readable record for each |
| `.bug-severity.md`, `.summary-findings.md` | severity and likelihood; the findings in one line each |
