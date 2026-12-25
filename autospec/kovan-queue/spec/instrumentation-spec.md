# Instrumentation spec

How a run of `kovan-queue` becomes a trace that `Trace_array.tla`, `Trace_seg.tla` or
`Trace_disruptor.tla` can check against the model of the same name. The hooks are applied by
`../harness/instrument.py` to a private copy of the crate (the crate in the repository is not
changed); the recorder is `../harness/autospec.rs`; the scenarios are `../harness/scenarios`.
Line numbers are those of `kovan-queue/src/` at `db65b61`.

## 1. Trace event schema

The code under test is lock-free, so there is no one order of events to record. Each thread
writes its own events, in the order it makes them, to a buffer of its own (no shared write
between two operations of the code under test). `../harness/preprocess.py` joins the threads'
files into one JSON file:

```json
{"config": {"cap": 2, "start": 0, "breaks": []},
 "events": {"t1": [ {"event": "PushLoadTail", "start": 12, "end": 13, "pos": 4}, ... ],
            "t2": [ ... ]}}
```

| Field | Meaning |
|---|---|
| `config` | the constants of the run: capacity, segment size, first position or id, the producers, the consumers and what they wait for; `breaks`: the invariants that a finding breaks in this run (section 3) |
| `event` | the name of the action the event records |
| `start`, `end` | the interval in which the event's one operation ran: two readings of one monotonic clock that every thread reads (`std::time::Instant`), taken right before and right after the operation, replaced by their ranks over the whole run |
| other fields | what the operation itself observed or returned (below) |

There is no snapshot of shared state: in lock-free code a snapshot taken after an operation is
already stale. What is checked is what each operation observed (the value a load returned,
whether a compare-exchange won), which is exact, and the trace module requires the model's step
to observe the same in the state before the step. The model's state after every step is then
checked against the invariants of the trace module's configuration.

A thread's next event can be the next step unless another thread has an event left that ended
before this one started (`Viable`, `trace_common.tla`). TLC searches all orders that allows.

`Returned` is an event of the harness, not of the code: what a call answered. It is compared
with what the model says the call answered.

## 2. Action to code mapping

Each row is one hook: one event name, one action, recorded after the operation returned, with
the interval around the operation only. Positions and segment ids are recorded modulo 2^16.
Values and segments are recorded by the numbers the harness gave them.

### `ArrayQueue` (`array_queue.rs`, model `array_queue.tla`)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| PushStart | 100 | `PushStart` | `v`: the value's number |
| PushLoadTail | 102, 140 | `PushLoadTail` | `pos` = `tail` |
| PushLoadStamp | 107 | `PushLoadStamp` | `stamp` = the slot's stamp |
| PushCas | 115-118 | `PushCas` | `ok`: the tail was still the position; `to`: the next position, the jump at the end of the ring included |
| PushValue | 120-122 | `PushValue` | `v` |
| PushStamp | 123 | `PushStamp` | `stamp` stored |
| PushLoadHead | 131-132 | `PushLoadHead` | `pos` = `head`; with the fence before it |
| PopStart | 145 | `PopStart` | |
| PopLoadHead | 147, 184 | `PopLoadHead` | `pos` = `head` |
| PopLoadStamp | 152 | `PopLoadStamp` | `stamp` |
| PopCas | 160-163 | `PopCas` | `ok`; `to` |
| PopValue | 165 | `PopValue` | `v`: the number the slot held in the model |
| PopStamp | 168-169 | `PopStamp` | `stamp` stored |
| PopLoadTail | 175-176 | `PopLoadTail` | `pos` = `tail`; with the fence before it |
| IsEmptyStart, IsEmptyFirst, IsEmptySecond | 194-196 | the same names | `pos` = `head`, then `tail` |
| IsFullStart, IsFullFirst, IsFullSecond | 201-203 | the same names | `pos` = `head`, then `tail` |

`Returned` checks the answer of `push` (`ok` or the value back), of `pop` (the value's number or
`None`), of `is_empty` and `is_full`. `Dropped` checks that the drop of the queue dropped the
values the model says were left.

### `SegQueue` (`seg_queue.rs`, model `seg_queue.tla`)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| PushStart | 462 | `PushStart` | `v` |
| PushLoadTail | 469 | `PushLoadTail` | `seg` = the tail pointer |
| PushClaim | 470 | `PushClaim` | `id`, `i`: the tail word before the add |
| PushWrite | 488 | `PushWrite` | `seg`, `i`, `v` |
| PushLand | 489-492 | `PushLand` | `ok`: the cell was still empty |
| PushLoadNext | 509-522 | `PushLoadNext` | `seg`; `next`: the successor found; if none, `spare` (the segment this push made or kept), `to` (the id written to it) and `v` (the value in its first cell) |
| PushLink | 526 | `PushLink` | `ok`; `found`: the successor that was there |
| AdvanceWordLoad | 577 | `AdvanceWordLoad` | `id`, `i` = the tail word |
| AdvanceWordCas | 579-586 | `AdvanceWordCas` | `ok`; `id`, `i`: the word found; `to`: the word written |
| AdvancePointer | 564-567 | `AdvancePointer` | `ok` |
| CatchTailLoad | 594 | `CatchTailLoad` | `seg` = the tail pointer |
| CatchTailWord | 597 | `CatchTailWord` | `id`, `i` = the tail word |
| CatchTailNext | 600 | `CatchTailNext` | `next` |
| CatchTailCas | 604-607 | `CatchTailCas` | `ok` |
| LocateNext | 640 | `LocateNext` | `seg`, `next` |
| LocateHead | 644 | `LocateHead` | `seg` = the head pointer |
| PopStart | 740, 818 | `PopStart`, `TryPopStart` | |
| ViewHead | 658 | `ViewHead` | `id`, `i` = the head word |
| PopViewFree, PopView, IsEmptyView | 659 | `ViewTail` | `id`, `i` = the tail word; which of the three it is follows from where the thread is |
| PopLoadHead | 756, 834 | `PopLoadHead` | `seg` = the head pointer |
| TryPopState | 851 | `TryPopState` | `state` of the cell |
| PopClaim | 785-789, 856-860 | `PopClaim` | `ok`: the head word was still the one read |
| PopTake | 325 | `PopTake` | `state` before the swap; `v`: the value's number |
| IsEmptyStart | 904 | `IsEmptyStart` | |
| IsEmptyLoadHead | 919 | `IsEmptyLoadHead` | `seg` |
| DrainLoadNext | 674 | `DrainLoadNext` | `seg`, `next` |
| DrainWordLoad | 680 | `DrainWordLoad` | `id`, `i` = the head word |
| DrainWordCas | 682-690 | `DrainWordCas` | `ok`; `id`, `i` found; `to` written |
| CatchHeadLoad | 701 | `CatchHeadLoad` | `seg` = the head pointer |
| CatchHeadWord | 704 | `CatchHeadWord` | `id`, `i` |
| CatchHeadNext | 709 | `CatchHeadNext` | `next` |
| CatchHeadTail | 713 | `CatchHeadTail` | `seg` = the tail pointer |
| CatchHeadTailCas | 714-717 | `CatchHeadTailCas` | `ok` |
| CatchHeadCas | 719-723 | `CatchHeadCas` | `ok`; the retire at 729 belongs to the step |
| LenStart, LenFront, LenBack | 882-884 | the same names | the head word, then the tail word |
| Free | `Reclaimable::dealloc` of a segment | `Free` | `seg`: retired, and no guard that could reach it is left in the model |
| DropQueue | 943-968 | `DropQueue` | `values` dropped and `segments` walked = those of the model |

`Returned` checks what `push`, `pop`, `try_pop` (`None`, `Busy` or a value), `is_empty` and `len`
answered. A value is followed through its cell by its number, so a pop that returned another
value than the one the model has there is refused.

### The disruptor (`disruptor.rs`, model `disruptor.tla`)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| PublishStart | 626 | `PublishStart` | |
| Claim | 108-109, 200 | `Claim` | `seq` = the last claim + 1 |
| LoadList | 114, 204 | `LoadList` | `n`: how many gating sequences |
| LoadList, when it panics | 114 | `ClaimPanics` | the scenario records it where it catches the panic |
| Gate | 118, 208 | `Gate` | `k`: which gating sequence; `seq` read |
| Write | 632-633 | `Write` | `seq`; `v`: the event's number after the write |
| Abandon | the caller of `RingBuffer::next` | `Abandon` | the scenario records it: it calls `publish` for another sequence next |
| Publish | 131, 221-222 | `Publish` | `seq` |
| SignalLock, SignalNotify, SignalUnlock | 417-419 | the same names | |
| SpinAlert | 307, 337 | `SpinAlert` | `alerted` |
| SpinCursor | 310, 340 | `SpinCursor` | `seq`: what the barrier depends on |
| AfterAlert | 284 | `AfterAlert` | `seq` |
| BlockFirst | 390 | `BlockFirst` | `seq` |
| BlockLock | 392 | `BlockLock` | |
| BlockCondition | 393 | `BlockCondition` | `seq` |
| BlockAlert | 394 | `BlockAlert` | `alerted` |
| BlockSleep, BlockLock again | 397 | `BlockSleep`, `BlockRelock` | the interval of the whole `Condvar::wait` for both |
| BlockLast | 401 | `BlockLast` | `seq` |
| BlockUnlock | 402, and the return at 395 | `BlockUnlock` | |
| BarrierCheck | 254-257, from 238-250 | `BarrierCheck` | `seq`; `found`: the sequence in the slot's entry |
| Handle | 694-698 | `Handle` | `seq`; `v`: the number the slot held; `last`: the end-of-batch flag |
| HandlerPanics | 694, in the handler | `HandlerPanics` | `seq`; the scenario's handler records it and panics, and the thread ends |
| StoreSequence | 701 | `StoreSequence` | `seq` |
| RunAlerted | 704 | `RunAlerted` | `alerted` |
| CloseStart | 638 | `CloseStart` | |
| CloseAlert | 471 | `CloseAlert` | `k`: which barrier |
| CloseJoin | 647 | `CloseJoin` | `k`: which consumer |

The producer's drop is a thread of its own in the model (`Closer`), recorded as thread `m`.

### Actions with no event

- `CloseNext` (`disruptor.tla`): the closer goes on to the next barrier or to the joins. It
  touches nothing another thread can see. The trace module takes it as soon as it is enabled.
- `SpuriousWake`: `Condvar` may wake a thread for no reason. The trace configuration switches it
  off (`Spurious FALSE`); a run in which it happened would be refused. None was.
- The weak compare-exchange that fails though the value matches (`WeakCas`): off in the trace
  configuration, because it cannot happen on x86-64, where the traces were recorded.
- `LastTurn`, `BarrierClamp`, `FixedDepend`, `FixedAlert`: only with a suggested fix switched on.

### Code with no hook

- The pop's patience loop (`seg_queue.rs:777-782`): what it reads decides only how long the pop
  waits before its claim.
- The loop at `disruptor.rs:404-411`: as written its body cannot run (D-5). The hook there
  records `Unmodeled`, and `preprocess.py` refuses such a run. None was.
- The pins and the drops of the guards. When a guard ends, the model lets go of what it protects
  at the end of the call. `Free` checks the consequence.

### Model-only state

The ghosts: `saw`, `bad`, `np`, `nq`, the protection sets of the guards (`prot`), `nst` of a
segment that is not freed yet, `gave`, `dead`, `published`. A trace constrains them only through
the steps.

## 3. Special considerations

- **Clock.** On the machine these traces were recorded on the clock source is `tsc`, and a
  reading costs about 25 ns. The validation is sound for any width of the intervals.
- **Stores.** A plain store can stay in the processor's store buffer past the reading of the
  clock behind it. `preprocess.py` lets the interval of such a store end where the thread's next
  read-modify-write or lock ends, or the thread itself: there the recorder makes a fence, since
  whoever joins a thread sees all its stores. No fence is added to the code under test. Every
  interval is widened by 100 ns on both sides. Both only allow more orders.
- **Polling.** A thread that waits reads the same words again and again. A pass of such a loop
  that read exactly what the pass before it read is dropped: the words it reads only move
  forward, so they had that value all the time in between.
- **Pauses.** The recorder pauses a thread at random before a hook (none, a spin, a yield, a
  short sleep), from a seed, so that runs differ. Six scenarios stop a thread for 150
  microseconds at one named step (`array_never_full`, `seg_small_pointer`, `seg_small_link`,
  `seg_small_write`, `disruptor_chain_block`, `disruptor_no_gate`) to reach the states that are
  rare otherwise.
- **What the copy changes besides hooks.** Constructors that start a queue at a given position or
  segment id (so that a run crosses the wrap); a segment size of 2 for the `seg_small*` scenarios
  (32 in the others); a segment that kovan frees keeps its memory, so that a pointer names one
  segment for the whole run.
- **Thread exit.** kovan may free segments while a thread exits. The scenarios join their threads
  one by one with `JoinHandle::join`, which returns after the destructors ran.
- **Invariants.** Every safety invariant of the three models is checked on every state of a
  trace. A run that takes the path of a finding breaks one or two of them, as the code does: its
  scenario names them (`breaks`), and any other is still a failure (`OnlyNamed`). `validate.sh`
  prints which of them the order it found breaks.
- **Orders that did not happen.** The invariants are looked at in every order that the intervals
  allow, not only in the one that happened. A wide interval can so refuse a good trace; it
  cannot pass a bad one. That happened once: the last publish of a joined producer could be put
  behind the alert, which is the path of D-4. Since then the recorder marks the end of a thread
  (Stores, above).
- **Runs of the findings.** Seven of the eleven findings have a run that takes their path to its
  end (`../harness/trace-coverage.md`). The faults in them are real: a handler that panics, all
  65,536 thread IDs in use, a claim that is given up, a strategy of the user's own.
- **Seeded defects.** `instrument.py <crate> <copy> <defect>` adds one of eight defects to the
  copy (`DEFECTS`). Their traces are negative controls: the validation has to refuse them
  (`controls.sh`).
