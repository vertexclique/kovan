# Instrumentation spec

How a run of kovan becomes a trace that `Trace.tla` can check against `base.tla`. The
hooks are applied by `../harness/instrument.py` to a private copy of the `kovan` crate (the
crate in the repository is not changed); the recorder is `../harness/autospec.rs`; the
scenarios are `../harness/scenarios`. Line numbers are those of `kovan/src/` at `8eba37a`.

## 1. Trace event schema

kovan is lock-free, so there is no one order of events to record. Each thread writes its
own events, in the order it makes them, to a buffer of its own (no shared write between
two operations of the code under test). `../harness/preprocess.py` joins the threads'
files into one JSON file:

```json
{"events": {"t1": [ {"event": "PageLoad", "start": 12, "end": 13, "page": 0, "null": true}, ... ],
            "t2": [ ... ]}}
```

| Field | Meaning |
|---|---|
| `event` | the name of the action of `base.tla` the event records |
| `start`, `end` | the interval in which the event's one operation ran: two readings of one monotonic clock that every thread reads (`std::time::Instant`), taken right before and right after the operation, replaced by their ranks over the whole run |
| other fields | what the operation itself observed or returned (below) |

There is no snapshot of shared state: in lock-free code a snapshot taken after an
operation is already stale. What is checked is what each operation observed (the value a
load returned, whether a compare-exchange won), which is exact, and `Trace.tla` requires
the model's step to observe the same in the state before the step. The model's state after
every step is then checked against the invariants of `Trace.cfg`.

`Trace.tla` lets a thread's next event be the next step unless another thread has an event
left that ended before this one started (`Viable`), and searches all orders that allows.

## 2. Action to code mapping

Each row is one hook: one event name, one action. "After" means the event is recorded
after the operation returned, with the interval around the operation only.

### The table and thread IDs (`kovan/src/slot.rs`, the code the pull request changes)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| GlobalLoad | `slot.rs:862`, the load inside `GLOBAL.get_or_init` | `GlobalLoad` | `published`: a table was there |
| TableBuild | `slot.rs:684-716`, `ASMRState::boxed`, called by `get_or_init` | `TableBuild` | `nonzero`: the number of bytes of the new table that are not zero, read before it is published; must be 0 |
| TablePublish | `slot.rs:862`, the compare-exchange inside `get_or_init` | `TablePublish` | `won`: the table returned is the one this thread built |
| TidLoadHandedOut | `slot.rs:790` | `TidLoadHandedOut` | `handed` = `nextTid` |
| TidLoadWord | `slot.rs:792` | `TidLoadWord` | `w`; `seen`: the set bits of the word = the released IDs of that word |
| TidClaim | `slot.rs:799` | `TidClaim` | `id`: the lowest ID the load saw; `got`: it was still released |
| TidFreshLoad | `slot.rs:807` | `TidFreshLoad` | `cur` = `nextTid` |
| TidFreshCas | `slot.rs:823-826` | `TidFreshCas` | `cur`; `ok`: `nextTid` was still `cur` |
| CleanupRelease | `slot.rs:838`, `release_tid` | `CleanupRelease` | `tid`: the thread's ID |

`get_or_init` runs the load, the build and the compare-exchange inside one call, so the
three events are cut from readings taken around the call and inside its closure: the load
before the build starts, the publication after it ends.

### Pages (`kovan/src/slot.rs`, the code the pull request changes)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| PageLoad | `slot.rs:720` | `PageLoad` | `page`; `null`: no page was published for it |
| PageAlloc | `slot.rs:396`, `Box::new_uninit` | `PageAlloc` | |
| GroupZero | `slot.rs:582`, `write_bytes(0, 1)` | `GroupZero` | `g`: the group; `nonzero`: bytes of the group that are not zero after the write, must be 0 |
| GroupPairs | `slot.rs:583-584` | `GroupPairs` | `g`; `pairs`: the list words and era words are byte for byte those of `ThreadSlots::new` |
| GroupHelp | `slot.rs:585-587` | `GroupHelp` | `g`; `whole`: every word of the group is that of `ThreadSlots::new` and every byte outside the words is zero |
| PagePublish | `slot.rs:722-729` | `PagePublish` | `page`; `won`; `whole`: the number of whole groups of the page, read before the compare-exchange, must equal the model's (128) |

Every scenario thread first fills memory of the page's and the table's size with a pattern
and frees it (`autospec::dirty`), so the allocator hands kovan memory that is not zero:
`nonzero` and `whole` then show whether the code wrote every byte. The seeded defect
`no_zero` (below) shows that this is so.

### The reservation (`kovan/src/guard.rs`, `kovan/src/slot.rs`; not changed by the pull request)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| ClaimDone | `guard.rs:268`, `thread_slots(tid)` | `ClaimDone` | `tid` |
| ActClearTag | `slot.rs:607-617` | `ActClearTag` | `tagged`, `era`: the era word read |
| ActExchange | `slot.rs:618` | `ActExchange` | `prev`: `inv`, `empty` or `list` |
| EnterReadEpoch | `guard.rs:664` | `EnterReadEpoch` | `epoch` |
| UpdLoadFirst | `guard.rs:575` | `UpdLoadFirst` | `first`: `inv`, `empty` or `list` |
| UpdReadEpoch | `guard.rs:586` | `UpdReadEpoch` | `epoch` |
| UpdStoreEra | `guard.rs:587`, `guard.rs:590` | `UpdStoreEra` | `era` stored |
| TransReadEpoch | `guard.rs:705` | `TransReadEpoch` | `epoch` |
| LoadPtr | `guard.rs:357` | `LoadPtr` | |
| LoadEpoch | `guard.rs:360` | `LoadEpoch` | `epoch` |
| ColdStoreEra | `guard.rs:402` | `ColdStoreEra` | `era` stored |
| ColdLoadPtr | `guard.rs:406` | `ColdLoadPtr` | |
| ColdReadEpoch | `guard.rs:409` | `ColdReadEpoch` | `epoch` |
| LeaveMark | `slot.rs:638` | `LeaveMark` | `era` kept |
| LeaveExchange | `slot.rs:639` | `LeaveExchange` | `prev`: `inv`, `empty` or `list` |

A hook on a slot other than the thread's reservation (index 0 of its own ID), and the
entries of `escalate` (`guard.rs:423`) and `slow_path` (`guard.rs:737`), record `Unmodeled`
instead. `preprocess.py` refuses a run that has one, with the reason.

### Operations (recorded by the scenarios)

| Action | Recorded | Event | Fields |
|---|---|---|---|
| OpPin | before `kovan::pin()` | `OpPin` | |
| OpLoad | before `Atomic::load` | `OpLoad` | `g`: the guard's number among the guards its thread made |
| OpDrop | before the guard's drop | `OpDrop` | `g` |
| OpExit | last statement of the thread's body | `OpExit` | |

### Actions with no event

Steps of one thread's control flow that touch nothing another thread can see. `Trace.tla`
takes them as soon as they are enabled (`LocalLabels`, `IsLocal`): ClaimStart,
EnterActivate, EnterCold, EnterCold2, EnterDone, UpdActivated, DropLeft, DropDrain,
CleanupStart, CleanupLeave, CleanupLeft, CleanupPlace, PlaceLoop (no batch), PlaceDrain,
PlaceCheck, ExitDone, FlushStart, FlushPlace, Drain (empty cache), the end of a word or of
the pass in `alloc_tid`, and OpEnd (the thread's last destructor has run).

### Actions with no hook: not validated against traces

The retirement part of the model (`kovan_retire.tla`: OpReplace, ReplaceNew, ReplaceSwap,
OpRetireOwn, RetireOwnNew, RetireEnqueue, RetireTried, RetireCount, RetireAdvance,
RetireDrain, TryStart, ScanReadMax, ScanFirst, ScanEra, InsertNext, InsertCheckFirst,
InsertCheckEra, InsertExchange, InsertRollback, InsertLink, InsertCheckTag, InsertUndo,
InsertAdjust, PlaceLoop with a batch, PlaceAdvance, OpFlush), the traversal (TravSwap,
TravDec), Drain with a batch to free, and the exhaustion branch of TidFreshLoad (Panic).
These are transcribed from the code and model-checked; no recorded run checks them. The
five reproductions of `../confirmed-bugs.md` are the code-level evidence for the paths they
take.

### Model-only state

`pageSt`, `tableSt` (who owns a page or table), `pageMem` (which bytes of a group are
written; the trace checks the real bytes at each step instead), `stack`, `pc`, `loc`,
`guards`, `held`, `phase`, the history fields `panicked` and `exitTok`, and the flags
`nullDeref`, `badTrav`, `aborted`.

## 3. Special considerations

- **Clock.** `Instant` is one clock for all threads. With a `tsc` clock source a reading
  costs about 25 ns; on the machine these traces were recorded on the clock source is
  `hpet` and a reading costs about 2 microseconds, which widens every interval and with it
  the set of orders TLC has to search. The validation is sound for any width.
- **Thread-local destructors.** kovan's exit runs while the thread's thread-locals are
  destroyed. The recorder's own thread-locals have no destructor, so they stay usable
  there, and each thread's buffer is leaked and written out by the main thread after the
  thread was joined (`JoinHandle::join`, which returns after the destructors ran).
- **One scenario a process.** The table is built once in a process and the epoch starts at
  1, as in `Init`.
- **Constants.** `Trace.cfg` uses the code's values: 128 groups a page, 64 IDs a word of
  released bits, `MaxIds = 256` (two pages; the scenarios use at most 131 IDs).
- **Seeded defects.** `instrument.py <crate> <copy> <defect>` adds one of three defects to
  the copy: `no_zero` (a group's bytes are not zeroed), `short_page` (the last group of a
  page is not written), `id_before_page` (an ID is handed out before its page is
  published). Their traces must not validate (`controls.sh`).
- **What tracing changes.** Two clock readings around each operation, and a formatted line
  appended to a thread-owned buffer after it. The byte checks read memory that is private
  to its thread at that point (a page before its compare-exchange, a table inside the
  closure that built it).
