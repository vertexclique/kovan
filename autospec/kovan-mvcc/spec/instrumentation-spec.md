# Instrumentation spec

How a run of kovan-mvcc becomes a trace that `Trace.tla` (transactions) or `Trace_lock.tla`
(the lock table) can check against the model. The hooks are applied by
`../harness/instrument.py` to a private copy of the `kovan-mvcc` crate (the crate in the
repository is not changed; `kovan` and `kovan-map` are used as they are); the recorder is
`../harness/autospec.rs`; the scenarios are `../harness/scenarios`. Line numbers are those of
`kovan-mvcc/src/` at `db65b61`, in `percolator.rs` where only a line is given.

## 1. Trace event schema

A run has no one order of events to record. Each thread writes its own events, in the order it
makes them, to a buffer of its own (no shared write between two calls of the code under test).
`../harness/preprocess.py` joins the threads' files into one JSON file:

```json
{"model": "Trace", "external": false, "max_age": -1, "txns": 42, "keys": 3,
 "events": {"w1": [ {"event": "PwLock", "start": 12, "end": 13, "x": 4, "k": 1, "holder": 0}, ... ],
            "gc": [ ... ], "main": [ {"event": "Final", ...} ]}}
```

| Field | Meaning |
|---|---|
| `model` | the module that checks the run |
| `external`, `max_age` | constants of the run: external apply, and the age its collector gave `min_active_ts_bounded` (-1: it took `gc_watermark`) |
| `event` | the name of the action of the model the event records |
| `start`, `end` | the interval in which the event's one call ran: two readings of one monotonic clock that every thread reads (`std::time::Instant`), right before and right after the call, replaced by their ranks over the whole run |
| `x` | the transaction, numbered from 1 (the code's random `txn_id` in the raw files) |
| `k` | the key, numbered from 1 in the order of the keys' bytes (prewrite locks in that order) |
| other fields | what the call answered (below) |

There is no snapshot of shared state beside each event: taken after a call it would already be
stale. What is checked is what each call answered, which is exact, and `Trace.tla` requires the
model's step to answer the same in the state before the step. The last event (`Final`, by the
main thread once every other thread has ended) carries the whole state, read through the public
API (the registries' entries and whether the mutex is free by two functions the copy adds): every
lock, record and data version, both registries, the watermark, the next timestamp, the mutex. It
has to equal the model's, and every transaction of the model has to have ended.

`Trace.tla` lets a thread's next event be the next step unless another thread has an event left
that ended before this one started (`Viable`), and searches all orders that allows.

## 2. Action to code mapping

Each row is one hook: one event name, one action. "After" means the event is recorded after the
call returned, with the interval around the call only. `holder` is the lock's transaction (0:
none) and `lstart` its `start_ts`; `rts` and `rkind` are a record's timestamp and kind (0 and
`none`: no record).

### Begin and timestamps

| Action | Code | Event | Fields checked |
|---|---|---|---|
| OpBegin | 425, the load of `issued` | `OpBegin` | `lvl`; `bound` = `issued` |
| BgReg1 | 424, `register` | `BgReg1` | |
| BgTs, RdTs, CmTs | 13, `get_timestamp`, called at 426, 540, 718 | `Ts` | `ts` = the counter + 1 |
| BgMax, RdMax, CmMax | 14, `fetch_max` | `Max` | `prev` = `issued` before |
| BgReg2 | 427, `register` | `BgReg2` | `start_ts` |
| SrTs | an embedder's `ts_oracle().get_timestamp()` | `Ts` | `ts` |

### Reads and writes

| Action | Code | Event | Fields checked |
|---|---|---|---|
| OpWrite | 633, 644 (no width) | `OpWrite` | `k`, `kind` |
| OpRead | 519-520, the buffer | `OpRead` | `k`, `buffered` |
| RdLock, RdWait, RdGiveUp | 547, `get_lock`, with what 548-585 does with the answer | `RdLock` | `k`, `holder`, `lstart`; `then`: `go`, `wait` or `stop` |
| RdRec | 590, `get_latest_commit` | `RdRec` | `k`, `rts`, `rkind` |
| RdData | 600, `get_data` | `RdData` | `k`, `found` |
| (no step) | what `read` answered | `Got` | `err`; `val`: the `start_ts` of the transaction that wrote the value (0: none), which the scenarios write as the value |

### Commit

| Action | Code | Event | Fields checked |
|---|---|---|---|
| OpCommit | 661 (no width) | `OpCommit` | |
| PwLock | 772, `put_lock` | `PwLock` | `k`: the least key left; `holder` before (0: taken) |
| PwCheck | 785, `get_latest_write` | `PwCheck` | `k`, `rts`, `rkind` |
| PwRel | 775, 789, 796, `delete_lock` | `PwRel` | `k`: the least key left |
| PwData | 809, `put_data` | `PwData` | `k` |
| SsLock | 689, `lock` | `SsLock` | |
| SsVal | 701, `get_latest_commit` | `SsVal` | `k`, `rts`, `rkind` |
| CpGet | 819, `get_lock` | `CpGet` | `k`, `holder`, `lstart` |
| CpPut | 839, `put_write` | `CpPut` | `k`, `ts`, `kind` |
| CpDel | 842, `delete_lock` | `CpDel` | `k` |
| CsPut | 865, `put_write` | `CsPut` | `k`, `ts`, `kind` |
| CsGet | 868, `get_lock` | `CsGet` | `k`, `holder`, `lstart` |
| CsDel | 871, `delete_lock` | `CsDel` | `k` |
| CmInflight | 733-735 | `CmInflight` | |
| CmSunlock | the drop of the guard of 688 | `CmSunlock` | |
| CmUnreg | 665, 905, `unregister` | `CmUnreg` | |
| (no step) | what `commit` answered | `Answer` | `err`: the error's name or empty; `ts` |

### Rollback and unwinding

| Action | Code | Event | Fields checked |
|---|---|---|---|
| OpDrop | 902 (no width) | `OpDrop` | |
| RbInflight | 878, `unregister` | `RbInflight` | |
| RbGet | 883, `get_lock` | `RbGet` | `k`, `holder`, `lstart` |
| RbDLock | 886, `delete_lock` | `RbDLock` | `k` |
| RbDData | 887, `delete_data` | `RbDData` | `k` |
| RbRec | 894, `put_write` | `RbRec` | `k` |
| Unwind | 13, a panic of the oracle | `Unwind` | |

### The in-flight registry and external apply

| Action | Code | Event | Fields checked |
|---|---|---|---|
| OpRegister | 140, `insert_if_absent` | `OpRegister` | |
| ErEpoch | 144, `fetch_add` | `ErEpoch` | `epoch` before |
| ApApply | the embedder's own apply (the harness: no width) | `ApApply` | |
| ApMark | 328, `mark_txn_applied` | `ApMark` | |
| OpHorizon | the call of `safe_read_ts` (no width) | `OpHorizon` | |
| SrE1 | 164 | `SrE1` | `epoch`; `met`: the writers the pass met |
| SrWalk | 166, one `next` of the walk | `SrWalk` | `u`, `at`: its `start_ts` |
| SrE2 | 173 | `SrE2` | `epoch` |
| (no step) | what `safe_read_ts` answered | `Horizon` | `hz` |

### The collector

| Action | Code | Event | Fields checked |
|---|---|---|---|
| GcLoad | 394 | `GcLoad` | `bound` = `issued`; `met`: the transactions the walk met |
| GcWalk | 52, one `next` of the walk | `GcWalk` | `u`, `at`: the timestamp it is registered under |
| GcMark | what `gc_watermark` answered (no width) | `GcMark` | `w` |
| GcLoad, GcWalk, GcMark with an age | the embedder's draw from the oracle, 67 (one `next` of the walk), its watermark | the same | `bound` = the counter + 1 |
| GcWrites | `storage.rs:215-227` | `GcWrites` | `k`, `removed`: how many records went |
| GcDataKeep | `storage.rs:234-240` | `GcDataKeep` | `k`, `keep` |
| GcDataCut | `storage.rs:241-244` | `GcDataCut` | `k`, `removed` |

### The lock table (`lock_table.rs`, `Trace_lock.tla`)

| Action | Code | Event | Fields checked |
|---|---|---|---|
| OpTryLock | 52, `insert_if_absent` | `Claim` | `k`, `holder` before (0: taken) |
| Insert | 57, `insert` | `Insert` | `k`, `holder` before |
| OpUnlock | 76, `remove` | `Unlock` | `k`, `holder` removed |

### Actions with no event

The part of a walk that passes an entry that is not there (SrWalk and GcWalk of an absent
transaction): the code answers nothing for it. `Trace.tla` takes it as soon as the entry is
absent (`Passed`, `GcPassed`), which loses no behaviour: it changes nothing but that the walk
passed it. A transaction that stays registered for the whole walk and was not met stops the
trace, so the traces also check the map's contract for these walks.

### Actions with no hook: not validated against traces

- The resolver (`Rs*` in `mvcc_env.tla`): it is an embedder's, the crate has none.
- Unwinding anywhere but in the oracle's call. The states after it are the ones a stopped
  transaction leaves, which `MC_fault` searches.
- CpGet's failures (`PrimaryLockMissing`, `PrimaryLockMismatch`): nothing in the crate removes
  another transaction's lock. The hook records `Unmodeled`, and such a run is refused.
- The seeded branches and the suggested fixes (`Seeded`, `Fixed`).

### Model-only state

`reads`, `held`, `gone`, `applied`, `badTs`, and the fields `pt`, `todo`, `acq` of `tx` (the
code's loops and its commit point as data).

## 3. Special considerations

- **Clock.** `Instant` is one clock for all threads. The validation is sound for any width of the
  intervals; wide ones only leave more orders to search.
- **The buffer's and the read set's maps** belong to one transaction. Their walks (698, 848, 879)
  give the order of the keys, which the model leaves open, so no hook is needed there.
- **Panics.** The hook at 13 catches the oracle's unwinding, records it and lets it go on; the
  guard of 688 then records no event of its own (the model's `Unwind` releases the mutex in the
  same step, which can only be earlier than the code does, and nobody could take it between).
- **Constants.** `Trace.cfg` uses the code's values: 64 passes, 40 looks.
- **What tracing changes.** Two clock readings around each call, a formatted line appended to a
  thread-owned buffer after it, and after one event in four a sleep of up to 64 microseconds.
  Nothing is written that another thread reads.
