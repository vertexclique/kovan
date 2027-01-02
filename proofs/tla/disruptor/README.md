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
  marked as ended panics, with its claim never published. With no gating sequence a claim of
  the many-producer sequencer waits for the publish of its slot's turn before. Then it writes
  the slot and publishes (the cursor's store, or the availability record's), and signals.
- A consumer asks its barrier for its next sequence. The busy-spin and the yielding strategy
  look at the alert, then at the cursor of what the barrier depends on (the producers, or the
  consumer in front); the blocking strategy looks at that cursor first, then takes the lock,
  looks at the ring's cursor and at the alert, and sleeps; once the ring has the sequence it
  releases the lock and looks for the dependent cursor again, with a yield between two looks.
  After an alert a strategy answers what is left, else the alert. The barrier cuts the answer
  of a strategy that is not the crate's own at the dependent cursor, and every answer at the
  last sequence published without a gap (many producers). With nothing left to hand on, the
  barrier of the blocking strategy sleeps under the strategy's lock until that sequence is
  published or the barrier is alerted. The consumer hands each event of the batch to its
  handler, then stores its sequence. With nothing in the batch it asks again, unless it is
  alerted and its next sequence is still not published: then it stops.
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
  alerted or not, or changes nothing, so the spinning actions cover it. Where the barrier has
  nothing to hand on, the yielding strategy looks at the availability record until the
  sequence is published or the barrier alerted, and the blocking one of a build without `std`
  yields once: both are the spinning actions' next round, which looks at the same words.
- A strategy that is not the crate's own is one that answers a sequence too much
  (`OverAnswer`). The sequencers it is handed can only be read, so it has no step that changes
  the ring.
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
- `BlockingSleeps`: a consumer of the blocking strategy does not ask again for an event that
  is still written.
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

- **A blocking consumer behind another consumer slept for good** (`DR_mut_sleep_on_dependent`,
  `DR_mut_sleep_on_dependent_live`; D-5). It slept on the sequence of the consumer in front,
  and the only signals are a publish's and an alert's: once the ring was full, the publish
  waited for it. Only the raw types make such a chain. Fix: the blocking strategy sleeps on the
  ring's cursor, and then looks for the dependent one with a yield between two looks
  (`BlockOut`, `YieldCursor`, `YieldAlert`).
- **A wait strategy written by the user that answered too much made a data race**
  (`DR_mut_answer_trusted`, `DR_mut_answer_trusted_chain`; D-7). `WaitStrategy` is a safe
  trait, and the barrier trusted the answer up to the cut at the published sequences, which
  with one producer is no cut. Fix: a barrier takes the answer of the crate's own strategies
  as it is, and cuts any other's at the dependent cursor, read after the answer (`Cut`). The
  code also hands such a strategy sequencers that can only be read; a strategy that publishes
  through the one it is handed is not in the model.
- **The blocking strategy spun while an event was being written** (`DR_mut_block_asks_again`;
  D-9). With many producers a strategy answers from the claimed cursor, so for a sequence
  claimed and not published it answered, the barrier found nothing to hand on, and the consumer
  asked again at once. Fix: a barrier that has nothing to hand on waits the strategy's way for
  that publish or an alert before it answers: the blocking strategy sleeps under its lock
  (`PublishLock` to `PublishUnlock`), the yielding one looks at the record and yields every
  hundredth look, the busy-spin one is asked again as before. The last two are one list of
  actions here, as their waits are.
- **Many producers with no gating sequence wrote one slot at once** (`DR_mut_ungated_passes`;
  D-11). With no consumer registered the minimum of no sequence is `i64::MAX`, and two
  producers a turn apart were given the same slot. Only the raw types make a ring with no
  gating sequence and more than one producer. Fix: with no gating sequence a claim of the
  many-producer sequencer waits for the publish of the slot's turn before (`Turn`); each slot's
  record starts at the sequence of the turn before the first.

The last four were also put back in the code, 20 wrong versions of `disruptor.rs` and
`disruptor/wait.rs` in all (the sleep on the dependent cursor, an answer taken as it is, a view
that claims or publishes, a wait left out or one that never yields, a claim that waits for
nothing or for the wrong record, and so on): each fails a test of
`kovan-queue/tests/disruptor_wait.rs`, `disruptor_no_consumer.rs` or `wait_hook.rs`, and the
first two kinds also a property of `pbt/ephyra/tests/disruptor.rs` (2026-12-29).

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
| `DR_chain_block` | a consumer behind another one, blocking, stopped stage by stage | pass |
| `DR_over_answer` | a strategy of the user's that answers one sequence too much, one producer | pass |
| `DR_over_answer_chain` | the same, two producers, a consumer behind another one, only the one behind gates the ring | pass |
| `DR_ungated` | two producers and no gating sequence (raw types) | pass |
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
| `DR_live_chain_block` | a consumer behind another one, blocking, a ring that fills up | `AllDone` holds |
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
| `DR_mut_sleep_on_dependent` | 0.2.6: the blocking strategy sleeps on the dependent cursor, a consumer behind another one | `NoLostWakeup` broken |
| `DR_mut_sleep_on_dependent_live` | the same with a ring that fills up | `AllDone` broken |
| `DR_mut_answer_trusted` | 0.2.6: the answer of any strategy taken as it is, one producer | `NoSlotRace` broken |
| `DR_mut_answer_trusted_chain` | the same, two producers, a consumer behind another one | `NoSlotRace` broken |
| `DR_mut_block_asks_again` | 0.2.6: no wait for a sequence that is claimed and not published | `BlockingSleeps` broken |
| `DR_mut_ungated_passes` | 0.2.6: a claim that waits for nothing in a ring without a gating sequence | `NoSlotRace` broken |

Every property has a mutation that breaks it. `BlockingSleeps` is checked in every passing
configuration of the blocking strategy.

## Code map

A plain number is a line of `kovan-queue/src/disruptor.rs`, one with `w:` before it a line of
`kovan-queue/src/disruptor/wait.rs`.

| action | lines |
|---|---|
| `Pin`, `Claim` | 149, 150-151 (one producer); 253, 254-255 (many) |
| `Gate` | 156-167, 258-285; the mark at 68-74, 81-85 |
| `Turn` | 262-277; the record's start at 232-237 |
| `Write` | 591-592 |
| `Publish` | 173, 291-292 |
| `SignalLock`, `SignalNotify`, `SignalUnlock` | w:349, w:350, w:351 |
| `SpinAlert`, `SpinCursor` | w:173, w:176-178 (busy-spin); w:207, w:210-212 (yielding) |
| `AfterAlert` | w:148-155 |
| `BlockFirst` | w:292-295 |
| `BlockLock`, `BlockCondition`, `BlockAlert`, `BlockSleep` | w:301, w:302, w:303, w:306 |
| `BlockOut`, `YieldCursor`, `YieldAlert` | w:308, w:313-316, w:317-320 |
| `BlockUnlock` | w:304 |
| `Cut` | w:100, the strategy wrapped at w:63-78 |
| `PublishLock`, `PublishCondition`, `PublishAlert`, `PublishSleep`, `PublishUnlock` | 380-381 and 390-392, then w:361, w:362, w:362, w:363, w:365 |
| `BarrierCheck` | 312-319, 324-327 (from 377-379) |
| `EmptyAlert`, `EmptyPublished` | 670-679, with 396-400 |
| `Handle`, `StoreSequence` | 680-693, 694 |
| `HandlerPanics` | 687, with 708-715 |
| `RunAlerted` | 696-700 |
| `CloseAlert`, `CloseNext`, `CloseJoin` | 600-602 with 408-411; 609-615 |

This model began as the one the Specular check of the queue built from the code
(`autospec/kovan-queue/spec/disruptor.tla`, which stays as the record of the revision it
checked, with the fixes it suggested as switches); here it follows the code as it is.

## TLC results

The run recorded in `tlc-run.txt` (16 workers for a passing configuration, one for a
violation, at low priority on a 16-core machine): 51 of 51 configurations match
`EXPECTED.txt`, in 103 s of TLC time. The largest are `DR_size4` (2,476,683 distinct states,
12 s), `DR_multi_block` (1,054,325, 7 s), `DR_single_block` (562,912, 4 s), `DR_multi_spin`
(519,323, 5 s) and `DR_live_handler_panic_multi` (476,913, 18 s). Each of the 24
configurations expected to break a property (the witness and the 23 mutations) leaves its
counterexample in `<name>_counterexample.txt`.

The configurations are small: rings of 1, 2 and 4 slots, up to 3 producers and 3 consumers,
up to 6 events. What they show holds for those sizes; the code's arithmetic on sequences
(the mask, the wrap point) is the same at every size.
