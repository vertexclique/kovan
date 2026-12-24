# Instrumentation spec

How a run of kovan-map becomes a trace that `chained/Trace.tla` or `hopscotch/Trace.tla` can check
against its `base.tla`. The hooks are applied by `../harness/instrument.py` to a private copy of the
`kovan-map` crate (the crate in the repository is not changed); the hooks themselves are in
`../harness/hooks_chained.py` and `../harness/hooks_hopscotch.py`, the recorder is
`../harness/autospec.rs`, the scenarios are `../harness/scenarios`. Line numbers are those of
`kovan-map/src/` at `db65b61`.

## 1. Trace event schema

Both maps are lock-free, so there is no one order of events to record. Each thread writes its own
events, in the order it makes them, to a buffer of its own (no shared write between two operations
of the code under test). `../harness/preprocess.py` joins the threads' files into one JSON file:

```json
{"map": "chained", "seed": 1, "cap": 64, "panics": false, "keys": [1, 65], "nodes": 13, "tabs": 2,
 "events": {"m":  [ {"event": "Call", "start": 0, "end": 1, "o": "insert", "k": 1, "v": 9001}, ... ],
            "t1": [ {"event": "FindHead", "start": 40, "end": 43, "to": 2, "fl": 0}, ... ]}}
```

| Field | Meaning |
|---|---|
| `cap`, `keys`, `panics` | the map's first capacity, the keys the run used, whether a clone was made to panic: the model's constants |
| `nodes`, `tabs` | one more entry and one more table than the run made: bounds of the model. A bound that is too small can only refuse a trace, never accept one |
| `event` | the name of the action the event records, or of the operation when it stands for several (below) |
| `start`, `end` | the interval in which the event's one operation ran: two readings of one monotonic clock that every thread reads (`std::time::Instant`), taken right before and right after the operation, replaced by their ranks over the whole run |
| other fields | what the operation itself observed or wrote (below) |

There is no snapshot of shared state: in lock-free code a snapshot taken after an operation is already
stale. What is checked is what each operation observed (the word a load returned, whether a
compare-exchange won and the word it found), and `Trace.tla` requires the model's step to observe the
same. The model's state after every step is then checked against the invariants of `Trace.cfg`.

`Trace.tla` lets a thread's next event be the next step unless another thread has an event left that
ended before this one started (`Viable`), and searches all orders that allows.

**Addresses.** An entry or a table is named by its address, renumbered in the order they came up. An
address says less than an identity: kovan frees entries and the allocator hands them out again.
`Trace.tla` keeps which address each entry of the model has (`at`), binds it when the entry is linked,
and accepts an address that another entry has or had only when kovan's contract lets the allocator
hand it out (`Fresh`): that entry is retired and no guard that loaded it before is left.

## 2. Action to code mapping

A link word of the chained map is recorded as `to` (the node it names, 0 for none) and `fl` (its flags:
1 deleted, 2 frozen, 4 held). A control word of the hopscotch map as `hop` (the bits set), `g` (the guard
bit) and `s` (the move stamp). A compare-exchange carries `ok` and the word it found.

### Chained map: writes

| Action | Code | Event | Fields checked |
|---|---|---|---|
| WaitForResize | `hashmap/resize.rs:36-40` | `WaitForResize` | recorded when the latch was seen free |
| FindTable | `hashmap/walk.rs:72-73` | `FindTable` | `tab` |
| FindHead | `hashmap/walk.rs:75` | `FindHead` | `to`, `fl` of the bucket's head |
| FindNext | `hashmap/walk.rs:91` | `FindNext` | `node`; `to`, `fl` of its next |
| FindSnip | `hashmap/walk.rs:99-108` | `FindSnip` | `ok`, `to`, `fl` found |
| FindRetire | `hashmap/walk.rs:115` | `FindRetire` | `node` |
| Link | `hashmap.rs:294-300`, `388-394` | `Link` | `node`: a new address when it won, one that no node in use has when it lost; `ok`, `to`, `fl` found |
| ReadOwn | `hashmap.rs:363`, `V::clone` in `get_or_insert` | `ReadOwn` | `val` |
| CountIn | `hashmap.rs:464` | `CountIn` | `count` after it |
| MarkReplace | `hashmap.rs:321-327` | `MarkReplace` | as `Link` |
| MarkRemove | `hashmap/conditional.rs:302-312` | `MarkRemove` | `ok`, `to`, `fl` found |
| CountOut | `hashmap/conditional.rs:333` | `CountOut` | `count` after it |
| Unlink | `hashmap.rs:492-503` | `Unlink` | `ok`, `to`, `fl` found |
| UnlinkRetire | `hashmap.rs:505` | `UnlinkRetire` | `node` |
| HoldTake | `hashmap/conditional.rs:361-368` | `HoldTake` | `ok`, `to`, `fl` found |
| HeldRefuse | `hashmap/conditional.rs:388` | `HeldRefuse` | `to`, `fl` written |
| HeldRemove, HeldReplace, HeldLink | `hashmap/conditional.rs:380` | `HeldWrite` | `to`, `fl` written; the flags and the pointer tell the three apart |

### Chained map: reads

| Action | Code | Event | Fields checked |
|---|---|---|---|
| LookTable, LookHead | `hashmap/walk.rs:158-160` | `LookTable`, `LookHead` | `tab`; `to`, `fl` |
| LookNext | `hashmap/walk.rs:170` | `LookNext` | `node`; `to`, `fl` of its next |
| LookCheck, IterCheck | `hashmap/walk.rs:206`, `still_links` | `Check` | `to`, `fl` of the link before the run of deleted nodes |
| IterTable | `hashmap/iter.rs:40-42` | `IterTable` | `tab` |
| IterHead | `hashmap/iter.rs:134` | `IterHead` | `to`, `fl` |
| IterNext | `hashmap/iter.rs:141` | `IterNext` | `node`; `to`, `fl` |

### Chained map: resize, undo, clear

| Action | Code | Event | Fields checked |
|---|---|---|---|
| ResizeLatch | `hashmap/resize.rs:45-49` | `ResizeLatch` | `ok` |
| ClearLatch | `hashmap/resize.rs:84-90` | `ClearLatch` | |
| ResizeTable | `hashmap/resize.rs:57`, `92` | `ResizeTable` | `tab` |
| FreezeLoad | `hashmap/resize.rs:106-113` | `FreezeLoad` | `to`, `fl` (a held link is waited for and not recorded) |
| FreezeCas | `hashmap/resize.rs:116-125` | `FreezeCas` | `ok`, `to`, `fl` found |
| Publish | `hashmap/resize.rs:164-168` | `Publish` | `count` of the new table; `tab` |
| TableRetire | `hashmap/resize.rs:172` | `TableRetire` | `tab` |
| Unlatch | `hashmap/resize.rs:76`, `96`, `191` | `Unlatch` | |
| UndoStep | `hashmap/resize.rs:203-215` | `Thaw` | `to`, `fl` before the thaw |

Two events of this map are no step of the model: `Copy` (`hashmap/resize.rs:155`: a node the resizer
copied, with its address, key and value; the model makes the copy in the step that freezes the node's
next) and `Yield` (`hashmap/iter.rs:175`: an entry the iterator hands out, which has to be the next of
the ones the walk gathered).

### Hopscotch map: the home guard and the writes under it

| Action | Code | Event | Fields checked |
|---|---|---|---|
| WriteWait | `hopscotch.rs:197-201` | `WriteWait` | recorded when the latch was seen free |
| HomeTable, HomeLatch | `hopscotch.rs:259`, `262` | `HomeTable`, `HomeLatch` | `tab`; `latched` |
| HomeCtl, MoveCtl | `hopscotch/table.rs:538` | `GuardLoad` | `h`: the home (of the key, or of the entry to move); its word |
| HomeCas, MoveGuard | `hopscotch/table.rs:547-552` | `GuardCas` | `h`, `ok`, the word found |
| HomeScan | `hopscotch/table.rs:649-658`, `find_held` | `HomeScan` | `slot`, `node` of the key's entry, or `node` 0 |
| HomeRelease, HeldRefuse, MoveRelease | `hopscotch/table.rs:286` | `Release` | `h`, the word after it |
| HeldReplace | `hopscotch/table.rs:680` | `HeldReplace` | `slot`, `node` |
| ReplaceRetire, UnlinkRetire, ClearRetire | `hopscotch/table.rs:684`, `hopscotch/conditional.rs:249`, `342`, `hopscotch.rs:511` | `Retire` | `node` |
| HeldUnlink | `hopscotch.rs:298-301` | `HeldUnlink` | `slot` |
| CountOut | `hopscotch.rs:308` | `CountOut` | `prev`: the count before it; `shk`: the threshold read |
| PlaceLook, Probe | `hopscotch/table.rs:511-513`, `looks_free` | `Look` | `slot`, `free` |
| PlaceBit, PlaceCas, PlaceBack | `hopscotch/displace.rs:109-121` | `PlaceBit`, `PlaceCas`, `PlaceBack` | the word after it; `slot`, `ok`, `node` as in `Link` (-1: a compute's reservation) |
| CountIn | `hopscotch.rs:280` | `CountIn` | `count` after it |
| ReadOwn | `hopscotch.rs:411`, `V::clone` in `get_or_insert` | `ReadOwn` | `val` |
| ReservedFill | `hopscotch/conditional.rs:369-371` | `ReservedFill` | `slot`, `node` |
| ReservedDrop | `hopscotch/conditional.rs:380-382` | `ReservedDrop` | `slot` |

### Hopscotch map: displacement

| Action | Code | Event | Fields checked |
|---|---|---|---|
| MoveLoad | `hopscotch/displace.rs:153` | `MoveLoad` | `slot`, `node` |
| MoveSame | `hopscotch/displace.rs:204` | `MoveSame` | `same`: the entry is still there under its guard |
| MoveLink | `hopscotch/displace.rs:210-216` | `MoveLink` | `slot`, `ok` |
| MoveStamp | `hopscotch/displace.rs:221` | `MoveStamp` | `h`, the word after it: new bit and stamp |
| MoveFree | `hopscotch/displace.rs:227` | `MoveFree` | `slot` |

### Hopscotch map: reads

| Action | Code | Event | Fields checked |
|---|---|---|---|
| LookTable | `hopscotch.rs:220` | `LookTable` | `tab` |
| LookCtl, LookAgain | `hopscotch/table.rs:583`, `600` | `LookCtl`, `LookAgain` | `h`, its word |
| LookSlot | `hopscotch/table.rs:624` | `LookSlot` | `slot`, `node` |
| LookHit | `hopscotch.rs:225`, `346` | `LookHit` | `val` |
| IterTable | `hopscotch/iter.rs:39` | `IterTable` | `tab` |
| IterSlot | `hopscotch/iter.rs:171-179`, `209-226` | `IterSlot` | `slot`, `node`, `k`, `val`; `got`: yielded, or passed over as met before |

### Hopscotch map: resize, undo, clear

| Action | Code | Event | Fields checked |
|---|---|---|---|
| ResizeLatch | `hopscotch/resize.rs:98-104` | `ResizeLatch` | `ok` |
| ClearLatch | `hopscotch.rs:481-487` | `ClearLatch` | |
| ResizeTable | `hopscotch/resize.rs:108`, `hopscotch.rs:490` | `ResizeTable` | `tab` |
| HoldHome | `hopscotch/resize.rs:37-41` | `HoldHome` | `h`, its word before |
| Copy | `hopscotch/resize.rs:141-144`, `217` | `Copy`, `CopyPanic` | `cap`; `ok`: it fitted; then `nodes`: slot, address, key and value of every entry of the new table |
| Publish | `hopscotch/resize.rs:160-161` | `Publish` | `tab` |
| TableRetire | `hopscotch/resize.rs:165` | `TableRetire` | `tab` |
| FailedShrink | `hopscotch/resize.rs:173-176` | `FailedShrink` | `shk`: the threshold written |
| GiveHome | `hopscotch/resize.rs:50-53`, `223-228` | `GiveHome` | `h`, its word before |
| Unlatch | `hopscotch/resize.rs:111-113`, `178-182`, `hopscotch.rs:528` | `Unlatch` | |
| ClearSlot | `hopscotch.rs:499-509` | `ClearSlot` | `slot`, `node` (0: it was free) |
| ClearBits | `hopscotch.rs:517` | `ClearBits` | `h`, its word before |
| ClearCount | `hopscotch.rs:521-526` | `ClearCount` | `shk` written |

A clear's compare-exchange of a slot that failed would be recorded as `Unmodeled` (no writer runs then),
and `preprocess.py` refuses a run that has one.

### Calls (recorded by the scenarios)

| Event | Recorded | Fields checked |
|---|---|---|
| `Call` | before the call | `o`: the operation, `k`, `v` |
| `Return` | after it | `ans`: the value answered, 0 for none; `contains_key`: 1 or 0 |
| `Panicked` | when a clone of the call panicked and the panic was caught | |

### Actions with no event

`Probe` past its reach (`hopscotch/displace.rs:129-133`: the loop ends): it touches nothing another
thread sees, and `Trace.tla` takes it as soon as it is enabled. `CloneFirst` is a suggested fix and
`Revalidate`, `RetireEarly`, `CountLate` are planted defects: no trace has them.

### Model-only state

`pc`, `loc`, and all of `gh`: the abstract map, the values each call's key held, what each guard
protects, whether a thread's next node is born ahead of its guard (`ahead`), the walk records, and the
errors found (`err`).

## 3. Special considerations

- **Clock and fences.** A reading is a full fence, a serializing load fence, the clock, and the fence
  again, so that the operation between two readings takes its effect between them: a plain store has
  left the store buffer before the interval closes. A trace therefore cannot show an effect of a weak
  memory order (D-11 is checked under Miri, `../repro/gated/`). With `hpet` as the clock source a
  reading costs microseconds and widens every interval, and with it the set of orders TLC has to
  search; the validation is sound for any width.
- **Keys and values.** `u64`, or a wrapper of one that panics in `clone` on demand. Every value written
  is unique in its run. A key is its own hash (`BuildHasher` of the scenarios), as in the model.
- **Whole maps.** Every map starts empty and the calls that fill it are traced, so `TraceInit` is the
  model's `Init` with the code's capacity.
- **Constants.** `Trace.cfg` uses the code's values: 64 buckets at least, neighborhoods of 32 slots, a
  reach of 512, a shrink below a quarter.
- **The epoch.** `EpochMoves` is off: whether a node was born ahead of its guard cannot be read from the
  map. Reuse of an address is checked by `Fresh` instead of `Reuse`.
- **Seeded defects.** `instrument.py <crate> <copy> <defect>` plants one of twelve defects in the copy;
  the planted line records `Planted` when it acts, which `run.sh` requires and `preprocess.py` removes
  from the trace. Their traces must not validate (`controls.sh`).
- **Stops.** `after(event, n, then)` runs a closure right after the thread's `n`th event of a name. The
  `late_*` scenarios wait in it for another thread. It runs between two operations of the code and
  touches none of its state: the thread is held where the system could have held it.
- **What tracing changes.** Two clock readings around each operation, and a formatted line appended to a
  thread-owned buffer after it. The interleavings a traced run takes are therefore not those of the
  plain crate; the searches cover the others within their bounds.
- **A false refusal is possible, a false acceptance is not.** `Copy` binds the address of a copied node a
  moment after the step that made it; an address handed out again in between would be refused. It did
  not happen in the recorded runs.
