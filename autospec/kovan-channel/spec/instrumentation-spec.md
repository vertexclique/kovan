# Instrumentation spec

How a run of kovan-channel becomes a trace that `Trace.tla` checks against `base.tla`, or
`ClockTrace.tla` against `clock.tla` for the channels of `after` and `tick`. The hooks are
applied by `../harness/instrument.py` to a private copy of the crate (the crate in the
repository is not changed); the recorder is `../harness/autospec.rs`; the scenarios are
`../harness/scenarios`. Line numbers are those of `kovan-channel/src/` at `db65b61`.

## 1. Trace event schema

The crate is lock-free, so there is no one order of events to record. Each thread writes its
own events, in the order it makes them, to a buffer of its own (no shared write between two
operations of the code under test). `../harness/preprocess.py` joins the threads' files into
one JSON file:

```json
{"chans": [ {"flavor": "bounded", "cap": 1, "tx": 2, "rx": 1} ],
 "events": {"s1": [ {"event": "OpStart", "start": 0, "end": 0, "op": "send", "c": 1, "v": 1001, "arms": []},
                    {"event": "GoneLoad", "start": 1, "end": 2, "c": 1, "gone": false},
                    {"event": "LenLoad", "start": 3, "end": 4, "c": 1, "len": 0}, ... ],
            "r1": [ ... ]}}
```

| Field | Meaning |
|---|---|
| `chans` | the channels of the run: `unbounded`, `bounded` or `rendezvous`, the capacity (1 slot for a rendezvous, 0 for none), and how many sending and receiving handles there are; for a clock, instead, `clock`: when its first message is due and its period (0: none), in nanoseconds from its start |
| `event` | the name of the hook: the operation of the code the event records |
| `start`, `end` | the interval in which the event's one operation ran: two readings of one monotonic clock that every thread reads (`std::time::Instant`), taken right before and right after the operation, replaced by their ranks over the whole run |
| `c`, `l`, `sg`, `e` | which channel; which wait list (its channel and `S`, `R` or `A`: senders, receivers, acks); which signal (its maker and number); which entry of a list (its signal and ticket, empty for a free slot) |
| other fields | what the operation itself observed or returned (below) |

Nodes are shown by the value they carry (the first dummy node by 0, null by -1), and a value
is made from the number of its sender and its place in what that sender sends, so a trace says
which node an operation saw.

There is no snapshot of shared state: in lock-free code a snapshot taken after an operation is
already stale. What is checked is what each operation observed (the value a load returned,
whether a compare-and-swap won), which is exact, and the trace modules require the model's
step to observe the same in the state before the step. The model's state after every step is
then checked against the invariants of `Trace.cfg` and `ClockTrace.cfg`.

A thread's next event may be the next step unless another thread has an event left that ended
before this one started (`Viable` in `TraceLog.tla`); TLC searches all orders that allows.

## 2. Action to code mapping

Each row is one hook. An event is recorded after its operation returned, with the interval
around the operation only. "`=`" is the check against the model's state before the step; the
model's label is checked in every row.

### The queue (`flavors/unbounded.rs`)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| SendTail, SendNext | 204, 205 | `SendTail`, `SendNext` | `tail`, `next`: the nodes loaded |
| SendLink | 211-219 | `SendLink` | `v`: the value linked; `ok`: `next` was still null |
| SendSwing | 222-228 | `SendSwing` | `ok`: the tail was still the one loaded |
| SendHelp, TryHelp | 240-246, 280-286 | `TailHelp` | `ok`, the same |
| TryHead, TryTail, TryNext | 271, 272, 273 | `TryHead`, `TryTail`, `TryNext` | the nodes loaded |
| TryTake | 297-303 | `TryTake` | `v`: the value of the node taken; `ok`: the head was still the one loaded |
| EmptyHead, EmptyTail, EmptyNext | 476, 477, 478 | `EmptyHead`, `EmptyTail`, `EmptyNext` | the nodes loaded |

### Flags, handles and counters (`flavors/unbounded.rs`, `flavors/bounded.rs`)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| SendGone, BSendGone, BSendAgain2, AckGone, AckAgain2, PollGone, PollTakenGone | unbounded 196; bounded 262 | `GoneLoad` | `gone` |
| RecvDisc, RecvDisc2, RecvDisc3, RecvPolledDisc, SelDisc, SelReg, SelDisc2 | unbounded 262-263; bounded 538 | `DiscLoad` | `disc` |
| DropTx, DropTxDisc | unbounded 128, 130; bounded 95, 96 | `TxCount`, `DiscStore` | `count`: the handles before the drop |
| DropRx, DropRxGone | unbounded 155, 160; bounded 124, 125 | `RxCount`, `GoneStore` | `count`, the same |
| BSendLen, BSendAgain, PollLen | bounded 185, 193, 335 | `LenLoad` | `len` |
| BSendReserve, PollReserve | bounded 208-213, 336-341 | `LenTake` | `ok`: `len` was still the one loaded |
| TryLen | bounded 511 | `LenGive` | `len` before |
| BSendTicket, PollTicket | bounded 238 | `Ticket` | `ticket` = values sent before |
| TryTaken | bounded 514 | `TakenAdd` | `taken` before |
| AckTaken, AckAgain, PollTaken | bounded 70 | `TakenLoad` | `taken` |

### Wait lists (`waitlist.rs`)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| RegCount, RegTicket | 245, 246 | `RegCount`, `RegTicket` | `count`, `ticket` before |
| RegSlot | 260 | `RegSlot` | `i`: the slot; `e`: the entry in it |
| RegState | 264 (`is_notified`) | `RegState` | `waits`: the state of that entry's signal |
| RegTake | 267-272 | `RegTake` | `i`; `ok`: the slot still held what was loaded |
| RegChunk, RegLink | 194-195, 197-202 | `RegChunk`, `RegLink` | `more`: there is a next chunk; `ok`: this one linked it |
| RegUncount, NoUncount, AbUncount, UnUncount, NaUncount | 237, 388-389 | `Uncount` | `count` before |
| NoCount, NoAgain | 288, 331 | `NoCount`, `NoAgain` | `count` |
| NoNext, NaNext, UnNext | 217, 220 (the walk to the next chunk) | `NextLoad` | `more` |
| NoSlot, NaSlot, AbLoad, UnSlot | 302-307, 387, 342-345, 362-365 | `NoSlot`, `NaSlot`, `AbLoad`, `UnSlot` | `i`, `e` |
| NoTake, AbTake, UnTake | 232-236 (`take`) | `EntryTake` | `ok`: the slot still held the entry |
| NaCount, UnCount | 382, 360 | `NaCount`, `UnCount` | `count` |

### Signals (`signal.rs`)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| NoTry | 158-164, 483-489 | `NoTry` | `sg`; `ok`: the signal still waited |
| NaStore | 149-150, 474-475 | `NaStore` | `sg` |
| WakeUnpark | 150, 163 (`unpark`) | `WakeUnpark` | |
| AbCancel, SelCancel | 169-171, 494-496 | `Cancel` | `sg`; `ok`: it still waited |
| WaitState | 200, 221 | `WaitState` | `sg`; `waits` |
| WaitClock | 224 | `WaitClock` | `over`: the deadline has passed |
| WaitPark | 201, 228 | `WaitPark` | the model has a token, or a deadline |
| BeginPoll | 468 (`was_woken`) | `BeginPoll` | `sg`; `woken` |
| CellTake | 343-347 | `CellTake` | `bits`: what the exchange found |
| CellBack | 353-358 | `CellBack` | `ok`: no wake came meanwhile |
| CellDeliver | 380 | `CellDeliver` | `bits` before the swap |
| WakeOr | 405 | `WakeOr` | `bits` before |
| WakeAnd | 411-412 | `WakeAnd` | `bits` before; `had`: a waker was in the cell |
| WakeWake | 427-428 | `WakeWake` | `p`, `w`: whose waker was woken, and which of its wakers (said by the waker itself) |

`NoTry` and `NaStore` of a thread's signal cover its store and the `unpark` in one hook with
two events, cut by a reading in between.

### A clock (`flavors/clock.rs`)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| TakeLoad, WaitDone, WaitDue and the loads of `is_disconnected`, `is_due`, `due` | 95, 123, 134, 150 | `DueLoad` | `due` |
| TakeNow, WaitNow and the readings of `is_due` | 99, 139, 153 | `ClockRead` | `now`: the reading, to which the model's clock is moved |
| TakeSwap | 111-114 | `TakeSwap` | `ok`: the due word was still the one loaded |
| WaitSleep | 162-163; the end of a `select!`'s wait at its due time (`signal.rs` 224) | `Sleep` | the clock is moved to the instant the wait was for |
| Fire | `flavors/bounded.rs` 733 hands the waker to the runtime's timer (the scenarios' own) | `Fire` | `at`, `p`, `w`: the timer held this waker of this task for this instant |

### Operations (recorded by the scenarios)

| Action | Recorded | Event | Fields checked |
|---|---|---|---|
| OpStart | before the call | `OpStart` | the operation, its channel or arms, the value sent; a deadline |
| OpReturn | after the call | `OpReturn` | `msg`: the value received; `res`: how it ended (`none`, `end`, `timeout`, `cancelled`) |
| OpPoll | before each poll of a future after its first | `OpPoll` | `w`: the number of the waker it is polled with; `woken`: the last one was woken since |
| OpDrop | before a pending future is dropped | `OpDrop` | |

### Actions with no event

Steps of one thread's control flow that touch nothing another thread can see. The trace
modules take them as soon as they are enabled; they are `LocalLabels` in `base.tla` and in
`ClockTrace.tla`. In the queue model: TryAcked, NaAfter, SendSent, BSendSent, RecvFirst,
RecvLook, RecvGot, RecvLast, RecvWoke, RecvOver, RecvGot2, DropRxAcks, DropRxMore, DropRxDrain,
AsyncRegister, AsyncList, RecvPolled, RecvPollAgain, PollSent, PollDone, PollTakenBegin,
SelStart, SelGot, SelLast, SelNext, SelEmpty, SelUnreg, SelWakeAll, SelPass, SelPassed, and
BeginPoll with nothing registered. (RegLate and AsyncCheck are at labels only a planted defect
or a suggested fix reaches.) In the clock model: First, WaitTake, UntilTake, PollTake2, PollLast,
SelTake, SelTake2, SelLast, SelQuit, and `is_disconnected` of a tick, which loads nothing.

### Steps of the code that are neither recorded nor modeled

The allocation, the retirement and the reclamation of nodes and entries (kovan's part: the
model records which nodes are retired and that each is once, `RetiredOnce`), the pin at the
start of an operation, the back-off of a sender that lost the slot count, and the drop of a
value no receiver took.

### Model-only state

`err` (what must never happen, set by the model's own checks), `vst`, `ret` and `given` (where each
value is, which nodes were retired, which due times were given), `lateV` (values linked by a send
that looked before the last receiver went), and in `loc` the fields `got`, `live`, `ready` and
`kept`. `pc`, `stack`, `ip` and `xp` are the model's program counters.

## 3. Special considerations

- **The fences.** The model is sequentially consistent, so the two `wakeup_fence` calls of the
  wakeup protocol are not steps of it and have no event. A trace of an x86-64 machine cannot
  show a missing one either. See the limits in `../summary.md`.
- **Clock readings.** `Instant` is one clock for all threads. On the machine these traces were
  recorded on, the clock source is `hpet` and a reading costs about 2 microseconds, which widens
  every interval and with it the set of orders TLC has to search. The validation is sound for
  any width.
- **Gates.** `autospec.rs` can stop a thread after a chosen operation of the code until another
  thread lets it go on (`stop`, `reached`, `open`). The `gated` and the last of the `timed`
  scenarios use them to put a run into a narrow window. A gate orders threads; it changes
  nothing they do.
- **Pauses.** In the free and the timed scenarios a thread stops for up to 20 microseconds after
  one operation in eight, so that the threads meet in more ways.
- **The clock model's time.** `ClockTrace.tla` moves the model's clock only to what the code
  read, or to the end of a wait. Times are below 2^31 nanoseconds from the clock's start (TLC's
  integers); the word's `NEVER` and `DONE` are written as the two largest of those.
- **A weak exchange.** `take` uses `compare_exchange_weak` (clock.rs 111). On x86-64 it fails only
  when the word changed, which is what `TakeSwap` checks; a machine whose exchange can fail for
  no reason would record events this check refuses.
- **CH-11 in a trace.** `recv` that parks for good is ended by the scenario with a token
  (`rescue` in `party.rs`); std lets a park return for no reason, and `Unparked` in
  `ClockTrace.tla` matches it. A `select!` in the same place is not recorded.
- **Seeded defects.** `instrument.py <crate> <copy> <defect>` plants one of nine defects in the copy;
  `instrument.py --defects` lists each with the scenario that shows it. Their traces must not
  validate (`controls.sh`).
- **What tracing changes.** Two clock readings around each operation, and a formatted line
  appended to a thread-owned buffer after it.
