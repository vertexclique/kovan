Real coverage: 55/55 (100.0%); 52/55 without event-only actions

Counted from 22 accepted traces with 8515 events. Recount with
`./coverage.py ../traces/RESULTS.txt ../traces/*.json`; an action counts only from a trace that
`validate.sh` accepted.

## Actions

The number beside a scenario is how many of its events are that action, over both of its traces.
`take_timestamp` has three callers and one hook; the script tells them apart by the step of the
transaction before it.

| Action | Status | Driven and observed by (events) | Reason if not covered |
|---|---|---|---|
| OpBegin | covered | skew 48, transfer 48, levels 46, collect 38, external 32, unwind 29, aged 8, late 6, pinned 6, queued 4 | |
| BgReg1 | covered | skew 48, transfer 48, levels 46, collect 38, external 32, unwind 29, aged 8, late 6, pinned 6, queued 4 | |
| BgTs | covered | skew 48, transfer 48, levels 46, collect 38, external 32, unwind 27, aged 8, late 6, pinned 6, queued 4 | |
| BgMax | covered | skew 48, transfer 48, levels 46, collect 38, external 32, unwind 27, aged 8, late 6, pinned 6, queued 4 | |
| BgReg2 | covered | skew 48, transfer 48, levels 46, collect 38, external 32, unwind 27, aged 8, late 6, pinned 6, queued 4 | |
| OpWrite | covered | transfer 96, levels 60, skew 50, collect 44, unwind 32, external 26, aged 6, late 4, pinned 4, queued 4 | |
| OpRead | covered | transfer 96, skew 80, levels 52, collect 22, unwind 20, late 6, queued 4, aged 2 | |
| RdTs | covered | levels 34 | |
| RdMax | covered | levels 34 | |
| RdLock | covered | transfer 96, skew 74, levels 43, collect 22, unwind 9, late 6, queued 4, aged 2 | |
| RdWait | covered | transfer 37, skew 32, levels 28, unwind 19, collect 12 | |
| RdGiveUp | covered | levels 9, unwind 9 | |
| RdRec | covered | transfer 96, skew 74, levels 43, collect 22, unwind 9, late 6, queued 4, aged 2 | |
| RdData | covered | transfer 76, skew 47, levels 31, collect 16, unwind 6, late 2 | |
| OpCommit | event only | skew 48, transfer 48, levels 40, external 30, collect 26, unwind 25, aged 6, late 6, pinned 6, queued 4 | |
| PwLock | covered | transfer 86, skew 46, levels 39, collect 32, unwind 29, external 24, aged 6, late 4, pinned 4, queued 4 | |
| PwCheck | covered | transfer 57, skew 34, collect 28, levels 27, external 24, unwind 18, aged 6, late 4, pinned 4, queued 4 | |
| PwRel | covered | transfer 33, levels 6, skew 5, external 4, collect 3, unwind 3 | |
| PwData | covered | transfer 36, skew 26, collect 22, external 20, levels 20, unwind 16, aged 6, late 4, pinned 4, queued 4 | |
| SsLock | covered | skew 21, levels 7, unwind 7, queued 4, late 2 | |
| SsVal | covered | skew 27, levels 10, unwind 6, queued 4, late 2 | |
| CmTs | covered | collect 22, transfer 18, levels 16, skew 16, external 15, unwind 7, aged 6, late 4, pinned 4, queued 2 | |
| CmMax | covered | collect 22, transfer 18, levels 16, skew 16, external 15, unwind 7, aged 6, late 4, pinned 4, queued 2 | |
| CpGet | covered | collect 22, transfer 18, levels 16, skew 16, external 15, unwind 7, aged 6, late 4, pinned 4, queued 2 | |
| CpPut | covered | collect 22, transfer 18, levels 16, skew 16, external 15, unwind 7, aged 6, late 4, pinned 4, queued 2 | |
| CpDel | covered | collect 22, transfer 18, levels 16, skew 16, external 15, unwind 7, aged 6, late 4, pinned 4, queued 2 | |
| CsPut | covered | transfer 18, skew 9, levels 6, external 5, collect 4, unwind 3 | |
| CsGet | covered | transfer 18, skew 9, levels 6, external 5, collect 4, unwind 3 | |
| CsDel | covered | transfer 18, skew 9, levels 6, external 5, collect 4, unwind 3 | |
| CmInflight | covered | collect 22, transfer 18, levels 16, skew 16, external 15, unwind 7, aged 6, late 4, pinned 4, queued 2 | |
| CmSunlock | covered | skew 21, levels 7, unwind 5, queued 4, late 2 | |
| CmUnreg | covered | skew 48, transfer 48, levels 46, collect 38, external 32, unwind 25, aged 8, late 6, pinned 6, queued 4 | |
| OpDrop | event only | collect 12, levels 6, aged 2, external 2 | |
| RbInflight | covered | transfer 30, levels 22, skew 20, collect 16, unwind 16, external 5, aged 2, queued 2 | |
| RbGet | covered | transfer 60, levels 38, skew 25, collect 18, unwind 18, external 6, queued 2 | |
| RbDLock | covered | skew 5, queued 2, unwind 2 | |
| RbDData | covered | skew 5, queued 2, unwind 2 | |
| RbRec | covered | skew 5, queued 2, unwind 2 | |
| Unwind | covered | unwind 6 | |
| OpRegister | covered | external 20, levels 8, pinned 4 | |
| ErEpoch | covered | external 20, levels 8, pinned 4 | |
| ApMark | covered | external 15, pinned 4 | |
| OpHorizon | event only | external 12, pinned 2 | |
| SrE1 | covered | external 285, pinned 82 | |
| SrWalk | covered | external 384, pinned 82 | |
| SrE2 | covered | external 285, pinned 82 | |
| GcLoad | covered | collect 27, aged 2, pinned 2 | |
| GcWalk | covered | collect 51, aged 2, pinned 2 | |
| GcMark | covered | collect 27, aged 2, pinned 2 | |
| GcWrites | covered | collect 81, aged 6, pinned 6 | |
| GcDataKeep | covered | collect 81, aged 6, pinned 6 | |
| GcDataCut | covered | collect 81, aged 6, pinned 6 | |
| OpTryLock | covered | locks 683 | |
| Insert | covered | locks 159 | |
| OpUnlock | covered | locks 128 | |
| ApApply, SrTs | excluded | | An embedder's own steps (its store, its own draw from the oracle); the harness makes and records them |
| RsSee, RsPrim, RsPDel, RsPData, RsPRec, RsLook, RsFPut, RsFDel, RsBDel, RsBData, RsBRec | excluded | | A resolver an embedder would write; the crate has none |
| OrLoad, PwIns, CsLate, RdPrewritten, SvLock, SvRec, NxLock, NxWait, NxRec, NxFirst, NxLate, LockGiveUp | excluded | | Steps of planted defects, of suggested fixes and of the commit planned without the mutex, not of the code |

## Unobservable Fields

| Field | Why it is not compared |
|---|---|
| `reads`, `held`, `gone`, `applied`, `badTs` | Records of the model only, for the invariants. What each read answered is compared on its own (event `Got`). |
| `tx.pt` | The commit point as data. The code has no such field: it is the write of the primary's record (`CpPut`, compared). |
| `tx.todo`, `tx.acq` | Where a loop of the code is (an iterator, and `acquired_locks`). Each key the loop comes to is compared: `PwLock`, `PwCheck`, `PwRel`, `PwData`. |
| `gc.top` | The greatest watermark any collection used, a record for the invariants. |
| `tx.old`, `rs` | A planted defect's local, and the resolver, which the crate does not have. |

A write of shared state (a lock, a record, a registration) is not read back beside its event: by
then another thread may have changed it. It is compared by what later calls answer, and by the
last event of every trace, `Final`, which compares the whole state with the model's.

## Bug-Relevant Paths

| Scenario or ledger row | Traces that reach the trigger path | Reason if none |
|---|---|---|
| Scenario 1, snapshot reads and first committer wins | `transfer-*`, `levels-*` | |
| Scenario 2, serializable commits | `skew-*`, `queued-*`, `late-*` | |
| Scenario 3, a transaction stopped between two steps | `unwind-*` (in a begin, a read and a commit) | A stop at the other calls: model checking only (`MC_fault`) |
| Scenario 4, collection beside readers | `collect-*`, `aged-*` | |
| Scenario 5, external apply and horizons | `external-*`, `pinned-*`, `levels-*` | |
| Scenario 6, the lock table | `locks-*` | |
| D-1 | `unwind-*` | |
| D-2 | `unwind-*` | |
| D-3 | `late-*` | |
| D-4 | `pinned-*` | |
| D-5 | `levels-*` | |
| D-6 | `locks-*` | |
| D-8 | `aged-*` | |

D-7, D-9, D-10 and D-11 are `Code Review` rows of the ledger: they have no interleaving to reach.
`../spec/findings.sh` checks that the recorded run breaks the finding's property in the model, one
trace a finding.

The panic of `unwind-*` is a real one: the scenario's oracle is an implementation of the crate's
public `TimestampOracle` trait, and it panics when the crate calls it at its own call site.
`queued-*`, `late-*`, `pinned-*` and `aged-*` let threads take turns, so the interleaving is
chosen; every step in them is the crate's own code.
