# The disruptor (`Disruptor.tla`)

One family of [kovan's TLA+ models](../README.md), which says how to run them.

## What is transcribed from the code

`kovan_queue::disruptor` (`kovan-queue/src/disruptor.rs`, `kovan-queue/src/disruptor/wait.rs`)
at the grain of its atomic steps: the claim word, the published cursor (one producer) or the
availability record (many producers), the ring's slots, each consumer's sequence and its
barrier's alert flag, and the blocking strategy's lock and condition variable.

- A publish pins, claims the next sequence, takes the minimum of the gating sequences one load
  at a time, and waits (yields and takes the minimum again) while its slot is still one a
  gating consumer has not finished. A producer that has to wait while one of those sequences is
  marked as ended panics, with its claim never published. Then it writes the slot and publishes
  (the cursor's store, or the availability record's), and signals.
- A consumer asks its barrier for its next sequence. The busy-spin and the yielding strategy
  look at the alert, then at the cursor of what the barrier depends on (the producers, or the
  consumer in front); the blocking strategy looks at the cursor first, then takes the lock,
  looks again, looks at the alert, and sleeps. After an alert a strategy answers what is left,
  else the alert. The barrier cuts the answer at the last sequence published without a gap
  (many producers). The consumer hands each event of the batch to its handler, then stores its
  sequence. With nothing in the batch it asks again, unless it is alerted and its next sequence
  is still not published: then it stops.
- A handler may panic, which ends its consumer; one that a `Disruptor` started marks its
  sequence as ended while the panic unwinds.
- The drop of the producer alerts every barrier (the flag's store, then the signal), then joins
  every consumer. A chain of consumers, which only the raw types make, is stopped stage by
  stage by the program (`StageDrop`).

What is left out or folded, and why it changes nothing:

- An event is its sequence: handlers and the update closure are the program's code.
- The busy-spin and the yielding strategy are one list of actions: their loops load the same
  words in the same order and differ in the pause only. The blocking strategy of a build
  without `std` (the cursor, the alert, a yield, and again) is that loop entered one look
  later: its first look at the cursor either answers what the spinning loop answers there,
  alerted or not, or changes nothing, so the spinning actions cover it.
- The gating list is made once, before any consumer runs (`launch`), and never changes in a
  run: `add_gating_sequences` while producers publish is the raw types' business and not
  modelled. The pin of a publish stands for the load of the list under its guard.
- The mark of an ended consumer is set in the step of its handler's panic. In the code it is set
  a moment later, while the panic unwinds, and a producer that looks before that only waits one
  round more.
- The panic that a producer's drop passes on (`resume_unwind`) is not a step: the drop has
  joined every consumer by then.
- A program that runs a processor again after its handler panicked (`BatchEventProcessor::run`
  can be called again) is not modelled: with `Marks` false a consumer that ended stays ended,
  and no configuration has both that and a handler that panics.
- Steps are sequentially consistent: the memory orders are not modelled here.

## Properties

- `NoSlotRace`: no slot is written while it is read, or written by two producers at once.
- `EventIntact`: what a consumer reads for a sequence is what that sequence's publish wrote.
- `OnlyPublished`: a handler is called only for a sequence a publish made available.
- `InOrderOnce`: a handler gets 0, 1, 2 and so on, each once.
- `StageOrder`: a consumer behind another one handles an event after that one is done with it.
- `GateHolds`: a producer writes a slot only once every gating consumer finished its last use.
- `NoDeadGate`: no producer goes on waiting for the sequence of a consumer that has ended.
- `NoLostWakeup`: a consumer asleep whose event is there, or whose barrier is alerted, has a
  signal on its way.
- `BlockingSleeps`: the blocking strategy answers only when an event can be handled.
- `AllHandledAtDrop`: when the producer's drop returns, every consumer whose handler did not
  panic has handled every event published (up to the first sequence nobody published).
- `AllDone` (the `*_live` configurations, under weak fairness of every thread): every publish
  returns or panics, and the drop returns.

## Findings fixed in 0.2.7, each put back by a mutation

Found by the Specular check of the queue (`autospec/kovan-queue`), present in 0.2.6.

- **A handler's panic stopped the producer for good** (`DR_mut_no_end_mark`,
  `DR_mut_no_end_mark_live`; D-2). The consumer's thread ended with its sequence where it was,
  the sequence kept gating the ring, and once the ring was full a publish never returned. Fix:
  a consumer that a `Disruptor` started marks its sequence while the panic unwinds
  (`run_to_its_end`), and a producer that has to wait looks at the marks of the sequences it
  waits for and panics (`stop_if_a_consumer_ended`); the drop of the producer passes the
  handler's panic on. `kovan-queue/tests/disruptor_handler_panic.rs` holds the code to it.
- **A pin that panicked left a sequence claimed and never published** (`DR_mut_claim_first`,
  `DR_mut_claim_first_live`; D-3). A publish claimed its sequence and then pinned, inside the
  load of the gating list; with no thread ID left the pin panics, and a program that catches
  the panic has a gap in the ring. With one producer the next publish handed the consumers the
  gap as an event. Fix: the pin first. `kovan-queue/tests/no_id.rs` holds the code to it.
- **An alerted consumer behind a sequence that is never published never stopped**
  (`DR_mut_empty_goes_on`; D-4). With many producers a strategy answers from the claimed
  cursor, the barrier cuts the answer at the gap, and the consumer asked again, for good: the
  join in the producer's drop never returned. Fix: a consumer that gets nothing, is alerted and
  finds its next sequence still not published stops (`BatchEventProcessor::run`).
  `kovan-queue/tests/disruptor_shutdown.rs` holds the code to it.

## Findings that are open

The model has these as the code does, so each configuration below breaks its property until
the code changes. They are the `DR_open_*` rows of `EXPECTED.txt`.

- **A blocking consumer behind another consumer sleeps for good** (`DR_open_chain_block`,
  `DR_open_chain_block_live`; D-5). It sleeps on the sequence of the consumer in front, and the
  only signals are a publish's and an alert's. Only the raw types make such a chain.
- **A wait strategy written by the user that answers too much makes a data race**
  (`DR_open_over_answer`, `DR_open_over_answer_chain`; D-7). `WaitStrategy` is a safe trait,
  and the barrier trusts the answer up to the cut at the published sequences, which with one
  producer is no cut.
- **The blocking strategy spins while an event is being written** (`DR_open_block_spins`; D-9).
  With many producers it answers from the claimed cursor, so for a sequence claimed and not
  published it answers, the barrier finds nothing to handle, and the consumer asks again at
  once.
- **Many producers with no gating sequence write one slot at once** (`DR_open_no_gate`; D-11).
  With no consumer registered the minimum of no sequence is `i64::MAX`, and two producers a
  turn apart are given the same slot. Only the raw types make a ring with no gating sequence.

## Configurations

| configuration | scenario | result |
|---|---|---|
| `DR_single_spin` | one producer, three consumers, spinning, a ring of two slots, six events | pass |
| `DR_single_block` | one producer, three consumers, blocking with spurious wakeups, four events | pass, `BlockingSleeps` among it |
| `DR_multi_spin` | three producers, two consumers, spinning, two events each | pass |
| `DR_multi_block` | two producers, two consumers, blocking with spurious wakeups, three events each | pass |
| `DR_size1` | a ring of one slot, three producers, two consumers | pass |
| `DR_size4` | a ring of four slots, two producers, two consumers, four events each | pass |
| `DR_chain_spin` | a consumer behind another one (raw types), spinning, stopped stage by stage | pass |
| `DR_chain_last_gates` | the same, only the one behind gates the ring | pass |
| `DR_chain_multi` | the same on the many-producer sequencer, two producers | pass |
| `DR_handler_panic` | a handler may panic, one producer | pass |
| `DR_handler_panic_multi` | handlers may panic, two producers | pass |
| `DR_pin_panic_single` | the pin of a publish may panic, one producer | pass |
| `DR_pin_panic_multi` | the same, two producers | pass |
| `DR_gap_multi` | a producer of the raw ring claims and never publishes, two producers, a ring of four slots | pass |
| `DR_live_single_spin`, `DR_live_single_block` | one producer, two consumers, weak fairness | `AllDone` holds |
| `DR_live_multi_spin`, `DR_live_multi_block` | two producers, one consumer, weak fairness | `AllDone` holds |
| `DR_live_handler_panic` | a handler may panic and the ring fills up, one producer | `AllDone` holds |
| `DR_live_handler_panic_multi` | handlers may panic, two producers, two consumers | `AllDone` holds |
| `DR_live_pin_panic` | the pin may panic, the many-producer sequencer | `AllDone` holds |
| `DR_live_gap` | a claimed sequence given up (raw ring) | `AllDone` holds |
| `DR_wit_chain_alerted_at_once` | witness: every barrier of a chain alerted at once, as the drop does for consumers side by side | `AllHandledAtDrop` broken |
| `DR_mut_claim_first` | 0.2.6: the claim, then the pin, one producer | `OnlyPublished` broken |
| `DR_mut_claim_first_live` | the same, the many-producer sequencer | `AllDone` broken |
| `DR_mut_no_end_mark` | 0.2.6: nothing marks the sequence of a consumer that ended | `NoDeadGate` broken |
| `DR_mut_no_end_mark_live` | the same with a ring that fills up | `AllDone` broken |
| `DR_mut_empty_goes_on` | 0.2.6: an alerted consumer that gets nothing asks again | `AllDone` broken |
| `DR_mut_publish_first` | a publish made before the slot is written | `NoSlotRace` broken |
| `DR_mut_publish_first_event` | the same | `EventIntact` broken |
| `DR_mut_no_gate` | a claim that does not wait for the consumers | `GateHolds` broken |
| `DR_mut_gate_late` | a wrap point one sequence too far | `NoSlotRace` broken |
| `DR_mut_seq_first` | a consumer's sequence stored before the batch is handled | `NoSlotRace` broken |
| `DR_mut_multi_unchecked` | a many-producer barrier that takes the claimed cursor for the published one | `OnlyPublished` broken |
| `DR_mut_avail_flag` | an availability record that does not say which lap | `OnlyPublished` broken |
| `DR_mut_skip_batch` | a consumer that handles only the last event of a batch | `InOrderOnce` broken |
| `DR_mut_signal_no_lock` | a signal without the lock | `NoLostWakeup` broken |
| `DR_mut_alert_no_signal` | an alert that wakes nobody | `NoLostWakeup` broken |
| `DR_mut_alert_drops` | an alert that stops a consumer with events left | `AllHandledAtDrop` broken |
| `DR_mut_behind_ring` | a second stage that waits for the producers | `StageOrder` broken |
| `DR_open_chain_block`, `DR_open_chain_block_live` | open, D-5 | `NoLostWakeup`, `AllDone` broken |
| `DR_open_over_answer`, `DR_open_over_answer_chain` | open, D-7 | `NoSlotRace` broken |
| `DR_open_block_spins` | open, D-9 | `BlockingSleeps` broken |
| `DR_open_no_gate` | open, D-11 | `NoSlotRace` broken |

Every property has a mutation that breaks it but `BlockingSleeps`, which the open finding D-9
breaks.

## Code map

A plain number is a line of `kovan-queue/src/disruptor.rs`, one with `w:` before it a line of
`kovan-queue/src/disruptor/wait.rs`.

| action | lines |
|---|---|
| `Pin`, `Claim` | 149, 150-151 (one producer); 247, 248-249 (many) |
| `Gate` | 156-167, 252-263; the mark at 68-74, 81-85 |
| `Write` | 546-547 |
| `Publish` | 173, 269-270 |
| `SignalLock`, `SignalNotify`, `SignalUnlock` | w:202, w:203, w:204 |
| `SpinAlert`, `SpinCursor` | w:55, w:58-60 (busy-spin); w:85, w:88-90 (yielding) |
| `AfterAlert` | w:30-37 |
| `BlockFirst` | w:151-152 |
| `BlockLock`, `BlockCondition`, `BlockAlert`, `BlockSleep` | w:153, w:154, w:155, w:158 |
| `BlockLast`, `BlockUnlock` | w:162, w:163 |
| `BarrierCheck` | 290-297, 302-305 (from 345-347) |
| `EmptyAlert`, `EmptyPublished` | 625-634, with 351-355 |
| `Handle`, `StoreSequence` | 635-644, 645 |
| `HandlerPanics` | 638, with 659-666 |
| `RunAlerted` | 647-651 |
| `CloseAlert`, `CloseNext`, `CloseJoin` | 555-557 with 363-366; 564-570 |

This model began as the one the Specular check of the queue built from the code
(`autospec/kovan-queue/spec/disruptor.tla`, which stays as the record of the revision it
checked, with the fixes it suggested as switches); here it follows the code as it is.

## TLC results

The run recorded in `tlc-run.txt` (8 workers for a passing configuration, one for a
violation, at low priority on a 16-core machine shared with other work): 46 of 46
configurations match `EXPECTED.txt`, in 125 s of TLC time. The largest are `DR_size4`
(2,476,683 distinct states, 19 s), `DR_multi_block` (1,298,487, 11 s), `DR_multi_spin`
(519,323, 8 s), `DR_single_block` (485,715, 5 s) and `DR_live_handler_panic_multi` (476,913,
24 s). Each of the 24 configurations expected to break a property (the witness, the 17
mutations and the 6 rows of the open findings) leaves its counterexample in
`<name>_counterexample.txt`.

The configurations are small: rings of 1, 2 and 4 slots, up to 3 producers and 3 consumers,
up to 6 events. What they show holds for those sizes; the code's arithmetic on sequences
(the mask, the wrap point) is the same at every size.
