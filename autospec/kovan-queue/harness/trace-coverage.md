Real coverage: 89/89 (100.0%); 74/89 without event-only actions

## Actions

### `array_queue.tla`, 15 traces

| Action | Status | Driven and observed by | Outcomes |
|---|---|---|---|
| PushStart | covered | 336 events in 15 traces (`array_cap1-1.json`) |  |
| PushLoadTail | covered | 384 events in 15 traces (`array_cap1-1.json`) |  |
| PushLoadStamp | covered | 384 events in 15 traces (`array_cap1-1.json`) |  |
| PushCas | covered | 149 events in 15 traces (`array_cap1-1.json`) | wins: 146, loses: 3 |
| PushValue | covered | 146 events in 15 traces (`array_cap1-1.json`) |  |
| PushStamp | covered | 146 events in 15 traces (`array_cap1-1.json`) |  |
| PushLoadHead | covered | 224 events in 12 traces (`array_cap1-1.json`) |  |
| PopStart | event only | 330 events in 15 traces (`array_cap1-1.json`) |  |
| PopLoadHead | covered | 384 events in 15 traces (`array_cap1-1.json`) |  |
| PopLoadStamp | covered | 384 events in 15 traces (`array_cap1-1.json`) |  |
| PopCas | covered | 155 events in 15 traces (`array_cap1-1.json`) | wins: 146, loses: 9 |
| PopValue | covered | 146 events in 15 traces (`array_cap1-1.json`) |  |
| PopStamp | covered | 146 events in 15 traces (`array_cap1-1.json`) |  |
| PopLoadTail | covered | 221 events in 15 traces (`array_cap1-1.json`) |  |
| IsEmptyStart | event only | 24 events in 3 traces (`array_cap4-1.json`) |  |
| IsEmptyFirst | covered | 24 events in 3 traces (`array_cap4-1.json`) |  |
| IsEmptySecond | covered | 24 events in 3 traces (`array_cap4-1.json`) |  |
| IsFullStart | event only | 60 events in 6 traces (`array_cap4-1.json`) |  |
| IsFullFirst | covered | 60 events in 6 traces (`array_cap4-1.json`) |  |
| IsFullSecond | covered | 60 events in 6 traces (`array_cap4-1.json`) |  |

### `seg_queue.tla`, 30 traces

| Action | Status | Driven and observed by | Outcomes |
|---|---|---|---|
| LocateNext | covered | 27 events in 13 traces (`seg_full-1.json`) | successor there: 27, none: 0 |
| LocateHead | covered | 27 events in 13 traces (`seg_full-1.json`) |  |
| PushStart | covered | 474 events in 30 traces (`seg_full-1.json`) |  |
| PushLoadTail | covered | 513 events in 30 traces (`seg_full-1.json`) |  |
| PushClaim | covered | 513 events in 30 traces (`seg_full-1.json`) |  |
| PushWrite | covered | 331 events in 30 traces (`seg_full-1.json`) |  |
| PushLand | covered | 331 events in 30 traces (`seg_full-1.json`) | lands: 316, cell taken: 15 |
| PushLoadNext | covered | 182 events in 30 traces (`seg_full-1.json`) | successor there: 17, none: 165 |
| PushLink | covered | 165 events in 30 traces (`seg_full-1.json`) | wins: 158, loses: 7 |
| AdvanceWordLoad | covered | 182 events in 30 traces (`seg_full-1.json`) |  |
| AdvanceWordCas | covered | 165 events in 30 traces (`seg_full-1.json`) | wins: 158, loses: 7 |
| AdvancePointer | covered | 180 events in 30 traces (`seg_full-1.json`) | wins: 152, loses: 28 |
| CatchTailLoad | covered | 9 events in 5 traces (`seg_small-3.json`) |  |
| CatchTailWord | covered | 9 events in 5 traces (`seg_small-3.json`) |  |
| CatchTailNext | covered | 2 events in 1 traces (`seg_small_push-2.json`) | successor there: 2, none: 0 |
| CatchTailCas | covered | 2 events in 1 traces (`seg_small_push-2.json`) | wins: 1, loses: 1 |
| PopStart | event only | 492 events in 30 traces (`seg_full-1.json`) | pop: 366, try_pop: 126 |
| ViewHead | covered | 835 events in 30 traces (`seg_full-1.json`) |  |
| PopViewFree | covered | 492 events in 30 traces (`seg_full-1.json`) |  |
| PopLoadHead | covered | 292 events in 24 traces (`seg_full-1.json`) |  |
| PopView | covered | 292 events in 24 traces (`seg_full-1.json`) |  |
| PopClaim | covered | 191 events in 24 traces (`seg_full-1.json`) | wins: 180, loses: 11 |
| PopTake | covered | 180 events in 24 traces (`seg_full-1.json`) | value: 165, empty cell: 15 |
| TryPopState | covered | 61 events in 11 traces (`seg_full_try-1.json`) | empty: 9, full: 48, taken: 4 |
| IsEmptyStart | event only | 45 events in 9 traces (`seg_small_ask-1.json`) |  |
| IsEmptyView | covered | 51 events in 9 traces (`seg_small_ask-1.json`) |  |
| IsEmptyLoadHead | covered | 12 events in 6 traces (`seg_small_link-1.json`) |  |
| DrainLoadNext | covered | 83 events in 23 traces (`seg_full-1.json`) | successor there: 64, none: 19 |
| DrainWordLoad | covered | 64 events in 23 traces (`seg_full-1.json`) |  |
| DrainWordCas | covered | 60 events in 23 traces (`seg_full-1.json`) | wins: 57, loses: 3 |
| CatchHeadLoad | covered | 123 events in 23 traces (`seg_full-1.json`) |  |
| CatchHeadWord | covered | 123 events in 23 traces (`seg_full-1.json`) |  |
| CatchHeadNext | covered | 59 events in 23 traces (`seg_full-1.json`) | successor there: 59, none: 0 |
| CatchHeadTail | covered | 59 events in 23 traces (`seg_full-1.json`) |  |
| CatchHeadTailCas | covered | 5 events in 3 traces (`seg_small_pointer-1.json`) | wins: 5, loses: 0 |
| CatchHeadCas | covered | 59 events in 23 traces (`seg_full-1.json`) | wins: 57, loses: 2 |
| LenStart | event only | 45 events in 9 traces (`seg_small_ask-1.json`) |  |
| LenFront | covered | 45 events in 9 traces (`seg_small_ask-1.json`) |  |
| LenBack | covered | 45 events in 9 traces (`seg_small_ask-1.json`) |  |
| Free | covered | 57 events in 23 traces (`seg_full-1.json`) |  |
| DropQueue | covered | 30 events in 30 traces (`seg_full-1.json`) |  |

### `disruptor.tla`, 42 traces

| Action | Status | Driven and observed by | Outcomes |
|---|---|---|---|
| PublishStart | event only | 366 events in 42 traces (`disruptor_block-1.json`) |  |
| Claim | covered | 366 events in 42 traces (`disruptor_block-1.json`) |  |
| LoadList | covered | 366 events in 42 traces (`disruptor_block-1.json`) | loaded: 363, panics: 3 |
| Gate | covered | 855 events in 39 traces (`disruptor_block-1.json`) |  |
| Write | covered | 360 events in 42 traces (`disruptor_block-1.json`) |  |
| Abandon | event only | 3 events in 3 traces (`disruptor_give_up-1.json`) |  |
| Publish | covered | 360 events in 42 traces (`disruptor_block-1.json`) |  |
| SignalLock | event only | 96 events in 9 traces (`disruptor_block-1.json`) |  |
| SignalNotify | event only | 96 events in 9 traces (`disruptor_block-1.json`) |  |
| SignalUnlock | event only | 96 events in 9 traces (`disruptor_block-1.json`) |  |
| SpinAlert | covered | 609 events in 30 traces (`disruptor_chain-1.json`) | alerted: 62, not alerted: 547 |
| SpinCursor | covered | 547 events in 30 traces (`disruptor_chain-1.json`) |  |
| AfterAlert | covered | 80 events in 39 traces (`disruptor_block-1.json`) |  |
| BlockFirst | covered | 121 events in 9 traces (`disruptor_block-1.json`) |  |
| BlockLock | event only | 137 events in 9 traces (`disruptor_block-1.json`) | at first: 67, after a wake: 70 |
| BlockCondition | covered | 137 events in 9 traces (`disruptor_block-1.json`) |  |
| BlockAlert | covered | 88 events in 9 traces (`disruptor_block-1.json`) | alerted: 18, not alerted: 70 |
| BlockSleep | event only | 70 events in 9 traces (`disruptor_block-1.json`) |  |
| BlockLast | covered | 49 events in 9 traces (`disruptor_block-1.json`) |  |
| BlockUnlock | event only | 67 events in 9 traces (`disruptor_block-1.json`) |  |
| BarrierCheck | covered | 263 events in 9 traces (`disruptor_late_publish-1.json`) | published: 177, not yet: 86 |
| Handle | covered | 653 events in 39 traces (`disruptor_block-1.json`) |  |
| HandlerPanics | covered | 3 events in 3 traces (`disruptor_handler_panic-1.json`) |  |
| StoreSequence | covered | 431 events in 39 traces (`disruptor_block-1.json`) |  |
| RunAlerted | covered | 66 events in 39 traces (`disruptor_block-1.json`) | alerted: 66, not alerted: 0 |
| CloseStart | event only | 42 events in 42 traces (`disruptor_block-1.json`) |  |
| CloseAlert | covered | 69 events in 39 traces (`disruptor_block-1.json`) |  |
| CloseJoin | covered | 69 events in 39 traces (`disruptor_block-1.json`) |  |
| CloseNext | excluded | | bookkeeping: which barrier the drop goes to next |
| SpuriousWake | excluded | | behavior of the operating system |
| LastTurn, FixedDepend, FixedAlert, BarrierClamp | excluded | | suggested fixes, not in the code |


"Outcomes" counts how the action ended, where it can end in more than one way. A 0 is a way that
no run took. "Event only" is an action that writes nothing the code can show: its event records
that it happened, and the model says whether it could.

The first line and the tables above are printed by `coverage.py ../traces/*.json`.

Ways that no run took, and why they can stay out:

- `LocateNext`, `CatchTailNext` and `CatchHeadNext` without a successor: the words never leave a segment
  that has none (`SuccessorThere` holds in every search), so the code's branches for it
  (`seg_queue.rs:601`, `641`, `710`) are never taken.
- `CatchHeadTailCas` that loses: another thread moved the tail pointer in between, and the loser goes on
  as after a win. The searches take that way (`SQ_two`).
- `RunAlerted` without an alert: only after `clear_alert`, which nothing in the crate calls and which is
  not in the model.

## Unobservable Fields

Fields of the models that no event shows, because the code has no such value.

| Model | Field | Why it has no counterpart |
|---|---|---|
| `array_queue.tla` | `np`, `nq` | ghosts: how many pushes and pops have claimed. They follow from the `PushCas` and `PopCas` events that win |
| | `saw`, `bad` | ghosts: what was the case during a call, and the wrong answers so far. The answers themselves are events (`Returned`) |
| `seg_queue.tla` | `prot` | what a guard protects. That is kovan's contract and no value of this crate. `Free` is refused while a guard in the model still protects the segment |
| | `nst` = `retired` | the retire is part of the step `CatchHeadCas`: the code hands the segment to kovan right after the exchange it won |
| | `maxdone`, `bal`, `saw`, `bad` | ghosts |
| `disruptor.tla` | `mutex`, `asleep` | they belong to the standard library's `Mutex` and `Condvar`. The calls are events, the state behind them cannot be read |
| | `dead` | the code keeps no record of a consumer that ended, which is D-2. The handler's panic is an event |
| | `handled`, `published`, `gave`, `bad` | ghosts |

The words, stamps, positions, sequences, flags and values of the code are all shown by the events
that read or write them.

## Bug-Relevant Paths

Whether a recorded run takes the path of each scenario of the brief and of each ledger row that is
to be checked with the model.

| Path | Traces | If none, why |
|---|---|---|
| Scenario 1, a slot taken for the wrong lap | `array_cap1`, `array_cap2`, `array_cap4`; `array_wrap` crosses the wrap of the positions | |
| Scenario 2, a segment handed over, passed and retired while others walk | `seg_full`, `seg_small`, `seg_small_push`, `seg_small_wrap`, `seg_small_pointer`, `seg_small_link`, `seg_small_write` | |
| Scenario 3, what `SegQueue` answers | `seg_full_try`, `seg_small_try`, `seg_small_ask` | |
| Scenario 4, one slot of the ring, one writer | `disruptor_spin`, `disruptor_yield`, `disruptor_block`, `disruptor_size1`, `disruptor_multi`, `disruptor_chain` | |
| Scenario 5, a thread that waits for something nobody will do | the traces of D-2 to D-5 and D-9 below | |
| Scenario 6, sizes, start and drop at the edge | none | sequential, and not in the models (D-6, D-8, D-10): reproductions only |
| D-1 | `array_never_full`: `IsFullTruthful` broken | |
| D-2 | `disruptor_handler_panic`: the consumer ends, its sequence stays, the drop says nothing | the second half, a `publish` that never returns, has no end to record: `repro/tests/test_bug2_handler_panic.rs` |
| D-3 | `disruptor_claim_panic`, one producer: `OnlyPublished` and `EventIntact` broken | with many producers the run never ends: `repro/tests/test_bug3_lost_claim_many_producers.rs` |
| D-4 | `disruptor_late_publish`: `AlertStops` broken until the publish comes | without that publish the run never ends: `repro/tests/test_bug4_claim_given_up.rs` |
| D-5 | `disruptor_chain_block`: `NoLostWakeup` broken; the next publish or the alert wakes the sleeper | the ring that is full, and so stands still, has no end to record: `repro/tests/test_bug5_consumer_behind_consumer_blocking.rs` |
| D-7 | `disruptor_over_answer`: `OnlyPublished` and `EventIntact` broken | a consumer behind another one, with many producers, was not recorded |
| D-9 | `disruptor_multi_block`: `BlockingSleeps` broken | |
| D-11 | `disruptor_no_gate`: `NoSlotRace` broken | |
