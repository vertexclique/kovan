# Instrumentation spec

How a run of kovan becomes a trace that `Trace.tla` can check against `base.tla`. The
hooks are applied by `../harness/instrument.py` to a private copy of the `kovan` crate (the
crate in the repository is not changed); the recorder is `../harness/autospec.rs`; the
scenarios are `../harness/scenarios`. Line numbers are those of `kovan/src/` at `20b660f`.

## 1. Trace event schema

kovan is lock-free, so there is no one order of events to record. Each thread writes its
own events, in the order it makes them, to a buffer of its own (no shared write between
two operations of the code under test). `../harness/preprocess.py` joins the threads'
files into one JSON file:

```json
{"ids": 65536, "dtor": 0, "ops": 0, "nodes": 67, "batches": 2,
 "events": {"t1": [ {"event": "PageLoad", "start": 12, "end": 13, "page": 0, "null": true}, ... ],
            "t2": [ ... ]}}
```

| Field | Meaning |
|---|---|
| `ids` | the thread IDs of the copy that ran: 65,536, or 128 for the scenarios with every ID in use (`no_id`, `id_in_exit`) |
| `dtor`, `ops` | which of the values its thread made (by number, 0 for none) has a destructor that calls kovan, and how many operations that destructor starts |
| `nodes`, `batches` | the most values one thread made, and the most batches one thread placed (counted by `preprocess.py`); with the three above, what `Trace.cfg` takes its constants from |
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

### The table and thread IDs (`kovan/src/slot.rs`)

| Action | Code | Fields checked |
|---|---|---|
| GlobalLoad | `slot.rs:934`, the load inside `GLOBAL.get_or_init` | `published`: a table was there |
| TableBuild | `slot.rs:684-716`, `ASMRState::boxed`, called by `get_or_init` | `nonzero`: the number of bytes of the new table that are not zero, read before it is published; must be 0 |
| TablePublish | `slot.rs:934`, the compare-exchange inside `get_or_init` | `won`: the table returned is the one this thread built |
| TidLoadHandedOut | `slot.rs:800` | `handed` = `nextTid` |
| TidLoadWord | `slot.rs:842`, in the pass of `try_alloc_tid` and in those of `claim_reused` | `w`; `seen`: the set bits of the word = the released IDs of that word |
| TidClaim | `slot.rs:857` | `id`: the lowest ID the load saw; `got`: it was still released |
| TidFreshLoad | `slot.rs:807` | `cur` = `nextTid`; with every ID handed out the model's next step is the first load of `claim_reused` |
| TidFreshCas | `slot.rs:822-825` | `cur`; `ok`: `nextTid` was still `cur` |
| CleanupSettle | `slot.rs:903`, `release_tid`, called by `cleanup` (`guard.rs:2004`) | `tid`: the thread's ID, which the model's exit gives back too |

`get_or_init` runs the load, the build and the compare-exchange inside one call, so the
three events are cut from readings taken around the call and inside its closure: the load
before the build starts, the publication after it ends.

A claim that finds no ID records its loads and nothing more; that it then found none is
checked by what follows it: `Panicked` after a pin (below), `BirthRefresh` where a retire,
a flush or an exit goes on without an ID, and no `EpochAdvance`.

### Pages (`kovan/src/slot.rs`)

| Action | Code | Fields checked |
|---|---|---|
| PageLoad | `slot.rs:720` | `page`; `null`: no page was published for it |
| PageAlloc | `slot.rs:396`, `Box::new_uninit` | |
| GroupZero | `slot.rs:582`, `write_bytes(0, 1)` | `g`: the group; `nonzero`: bytes of the group that are not zero after the write, must be 0 |
| GroupPairs | `slot.rs:583-584` | `g`; `pairs`: the list words and era words are byte for byte those of `ThreadSlots::new` |
| GroupHelp | `slot.rs:585-587` | `g`; `whole`: every word of the group is that of `ThreadSlots::new` and every byte outside the words is zero |
| PagePublish | `slot.rs:722-729` | `page`; `won`; `whole`: the number of whole groups of the page, read before the compare-exchange, must equal the model's (128) |

Every scenario thread first fills memory of the page's and the table's size with a pattern
and frees it (`autospec::dirty`), so the allocator hands kovan memory that is not zero:
`nonzero` and `whole` then show whether the code wrote every byte. The seeded defect
`no_zero` (below) shows that this is so.

### The reservation (`kovan/src/guard.rs`, `kovan/src/slot.rs`)

| Action | Code | Fields checked |
|---|---|---|
| ClaimDone | `guard.rs:300`, `thread_slots(tid)` | `tid` |
| ActClearTag | `slot.rs:607-617` | `tagged`, `era`: the era word read |
| ActExchange | `slot.rs:618` | `prev`: `inv`, `empty` or `list` |
| EnterReadEpoch | `guard.rs:769` | `epoch` |
| UpdLoadFirst | `guard.rs:680` | `first`: `inv`, `empty` or `list` |
| UpdReadEpoch | `guard.rs:691` | `epoch` |
| UpdStoreEra | `guard.rs:692`, `guard.rs:695` | `era` stored |
| TransReadEpoch | `guard.rs:810` | `epoch` |
| LoadPtr | `guard.rs:427` | |
| LoadEpoch | `guard.rs:430` | `epoch` |
| ColdStoreEra | `guard.rs:472` | `era` stored |
| ColdLoadPtr | `guard.rs:476` | |
| ColdReadEpoch | `guard.rs:479` | `epoch` |
| LeaveMark | `slot.rs:638` | `era` kept |
| LeaveExchange | `slot.rs:639` | `prev`: `inv`, `empty` or `list` |

### Births, the epoch and a retire (`kovan/src/guard.rs`, `kovan/src/reclaim.rs`)

| Action | Code | Fields checked |
|---|---|---|
| ReplaceNew, RetireOwnNew | `guard.rs:249-258`, `current_birth_epoch`, called where a value is made | event `NodeNew`; `birth`: the stamp the value gets |
| ReplaceSwap | the scenario's `Atomic::swap` | `old`: the value the pointer had |
| RetireAdvance, PlaceAdvance with an ID | `guard.rs:1390`, `increment_era` | event `EpochAdvance`; `epoch`: the epoch after it |
| RetireAdvance, PlaceAdvance without one | `guard.rs:330`, `refresh_birth` | event `BirthRefresh`; `epoch` read; the model leaves the epoch as it is |
| ScanReadMax | `guard.rs:1558` | `max` = `nextTid` |
| ScanFirst | `guard.rs:1565` | `i`: the slot; `first`: `inv`, `empty` or `list` |
| ScanEra | `guard.rs:1573` | `i`; `min`: the lowest birth of the batch; `covers`: the era word covers it and has no tag |
| InsertCheckFirst | `guard.rs:1652` | `i`; `left`: the slot was left |
| InsertCheckEra | `guard.rs:1658` | `covers` |
| InsertExchange | `guard.rs:1666` | `prev`: `inv`, `empty` or `list` |
| InsertRollback | `guard.rs:1678` | `ok`: the slot still had the entry |
| InsertLink | `guard.rs:1700-1706` | `ok`: the entry's link was still null |
| InsertCheckTag | `guard.rs:1725` | `left`: the era word has the tag |
| InsertUndo | `guard.rs:1726` | `ok`: the slot still had the entry |
| InsertAdjust | `guard.rs:1740` | `refs`: the batch's count after it |
| TravSwap | `reclaim.rs:279-283` | `last`: nothing was behind the entry |
| TravDec | `reclaim.rs:291` | `free`: the count was 1, so that the batch is freed |

A hook on a slot other than the thread's reservation (index 0 of its own ID), a scan that
finds a helper slot in use or a slot in a hand-over, a refs-node in a list, and the entries
of `escalate` (`guard.rs:493`), `slow_path` (`guard.rs:842`) and `help_thread`
(`guard.rs:1087`) record `Unmodeled` instead. `preprocess.py` refuses a run that has one,
with the reason.

### Operations (recorded by the scenarios)

| Action | Recorded | Fields |
|---|---|---|
| OpPin | before `kovan::pin()` | |
| OpLoad | before `Atomic::load` | `g`: the guard's number among the guards its thread made |
| OpDrop | before the guard's drop | `g` |
| OpReplace | before the value is made that replaces the shared one | `g`: the guard it is swapped in through; `give`: another thread retires what was replaced |
| OpRetireOwn | before a value of the thread's own is made and retired | |
| OpRetireGiven | before a value another thread replaced is retired | `n`: the value |
| OpFlush | before `kovan::flush()` | |
| DtorEnd | last statement of the destructor of a value that starts operations | |
| OpExit | last statement of the thread's body | |

### What a thread's own code saw (recorded by the scenarios; no step of the model)

| Event | Recorded | Checked |
|---|---|---|
| Loaded | after `Atomic::load` returned | `g`; `n`: the value it returned is the one the model's load returned |
| Panicked | where the panic of a `pin()` was caught | the thread has no guard, its pin count is 0, and the model's pin found no ID |
| Freed | in a value's destructor | `n`: the model has freed it, and no destructor of it ran before |

At the end of a trace every thread of the model has to have ended, none of them inside an
operation, and the values whose destructor ran have to be those the model freed, no more and
no fewer (`AtGoal`).

### Actions with no event

Steps of one thread's control flow that touch nothing another thread can see
(`Control`, `base.tla`), among them the end of a pass over the released IDs, whose loads are
recorded, and `CleanupSettle` where the exit keeps the ID or holds none. `Trace.tla` takes
them as soon as they are enabled (`IsLocal`), and so the thread's end (OpEnd) once its events
are done.

`exit_no_id` (`guard.rs:2042-2059`) runs `cleanup` again when a destructor it ran claimed
an ID. The model has no second call: its exit claims, places with or without an ID, and
settles in one place (`cu_start`, `cu_claimed`, `cu_settle`), which are the same steps in
the same order. The scenario `id_in_exit` records it.

### Model-only state

`pageSt`, `tableSt` (who owns a page or table), `pageMem` (which bytes of a group are
written; the trace checks the real bytes at each step instead), `stack`, `pc`, `loc`,
`guards`, `held`, `phase`, the history fields `panicked`, `missed`, `dry` and `exitTok`, and
the flags `nullDeref`, `badTrav`, `aborted`.

## 3. Special considerations

- **Clock.** `Instant` is one clock for all threads. With a `tsc` clock source a reading
  costs about 25 ns; with `hpet`, about 2 microseconds, which widens every interval and with
  it the set of orders TLC has to search. The validation is sound for any width.
- **Thread-local destructors.** kovan's exit runs while the thread's thread-locals are
  destroyed. The recorder's own thread-locals have no destructor, so they stay usable
  there, and each thread's buffer is leaked and written out by the main thread after the
  thread was joined (`JoinHandle::join`, which returns after the destructors ran).
- **One scenario a process.** The table is built once in a process and the epoch starts at
  1, as in `Init`.
- **Constants.** `Trace.cfg` uses the code's values: 128 groups a page, 64 IDs a word of
  released bits, a batch of 64 values, an epoch advance every 128 retires. `MaxIds` is 256
  (two pages) for a copy with 65,536 IDs, of which no scenario uses more than 131: a pass
  over the released IDs stops at the highest ID handed out, so the words above it are never
  read. It is 128 for `no_id` and `id_in_exit`, whose copy has one page.
- **One page.** `PAGES=1` changes one constant of the copy, `MAX_PAGES` (`slot.rs:342`), so
  that every ID can be handed out in a trace TLC can search. The code for "every ID was
  handed out" is the same for any number of them. The tests with all 65,536 are
  `kovan/tests/id_exhaustion.rs`.
- **Seeded defects.** `instrument.py <crate> <copy> <defect>` adds one of nine defects to the
  copy. In the first use: `no_zero` (a group's bytes are not zeroed), `short_page` (the last
  group of a page is not written), `id_before_page` (an ID is handed out before its page is
  published). What the code did before its fixes: `pin_count_kept` (D-1),
  `exit_ends_section` (D-2), `exit_stays_owed` (D-7), `exit_drops_kept` (D-8), `exit_inside`
  (D-9). What the fix of D-5 could have left out: `noid_exit_skips` (the exit of a thread with
  no ID does not place what the thread retired). Their traces must not validate
  (`controls.sh`).
- **What tracing changes.** Two clock readings around each operation, and a formatted line
  appended to a thread-owned buffer after it. The byte checks read memory that is private
  to its thread at that point (a page before its compare-exchange, a table inside the
  closure that built it).
