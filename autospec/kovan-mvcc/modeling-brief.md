# Modeling brief: kovan-mvcc, transactions over versioned keys

Source: this repository at `db65b61` (kovan-mvcc 0.2.7; its `src/` is byte for byte that of
0.2.6). Every `file:line` below is in `kovan-mvcc/src/` at that revision; `percolator.rs` is
meant where only a line is given. Audit trail: `analysis-report.md`. Defects as data:
`defect-ledger.json`. Finding IDs `D-n` are this crate's own; the core crate's are written
`kovan D-n`.

## 1. System overview

- **System:** kovan-mvcc, Rust, 1,562 lines (`percolator.rs` 908, `storage.rs` 250,
  `lock_table.rs` 125, `error.rs` 93, `timestamp_oracle.rs` 76, `lib.rs` 56, `backoff.rs` 54).
- **Category B (concurrent).** Threads run transactions over shared maps and one mutex; there is
  no message passing and no disk. The transaction protocol has the shape of a distributed one
  (two phases, a primary lock that decides, secondaries, a client that can stop between the
  phases), so the steps a transaction can stop at are modeled one by one.
- **Algorithm:** Percolator. A transaction takes `start_ts`, buffers its writes, and at commit
  locks its keys, checks each for a newer record, writes its data under `start_ts`, takes
  `commit_ts`, writes the primary's commit record (the commit point), then the secondaries'.
  A read at `ts` meets a lock taken at or before `ts` and waits, else reads the latest commit
  record at or below `ts` and the data it names.
- **Deviations from the reference that matter here:**
  - No lock is ever resolved by anyone but its holder: `LockInfo::primary_key` is written
    (756-762) and never read. There is no lock timeout and no roll forward.
  - Every step is a separate call of the `Storage` trait (`storage.rs:30-68`); nothing is a
    single-row transaction. `commit_primary` checks its lock (818) and writes the record (839)
    in two calls.
  - `IsolationLevel::Serializable` is backward validation: under one mutex per instance
    (`ssi_commit_lock`, 236) a committing transaction looks for a commit of a key it read above
    its `start_ts` (694-711). Only Serializable commits take the mutex.
  - A reader that waited long enough answers `Err(LockConflict)` (571-585), as the pluggable
    `BackoffStrategy` says.
  - Garbage collection is the caller's: `gc_watermark` (393-398) gives the bound,
    `Storage::gc_writes` and `gc_data` collect one key each.
  - An embedder can apply a commit's effects in a store of its own (external apply): an
    in-flight registry (113-194) and `safe_read_ts` (347-382) keep its readers off commits not
    applied yet.
- **Concurrency model:** OS threads; a `Txn` belongs to one thread at a time. Shared state: the
  oracle's counter, `issued` (229), the lock map, one mutexed ordered map a key for records and
  one for data (`storage.rs:88-97`), the two registries, the mutex.

## 2. Scenarios

### Scenario 1: a commit among readers and writers of the same keys

**Mechanism**: a commit is about 20 separate steps on shared maps; a reader or another writer can
run between any two. What makes them one: every lock is held before `commit_ts` is taken, each
record is written before its lock goes, and a read looks at the lock before the records.

**Evidence**:
- `prewrite` (740-814): pass 1 takes every lock (771-780), pass 2 looks for a newer record
  (783-804), pass 3 writes the data (807-811). A failure releases what it took.
- `commit_registered` (669-738): `commit_ts` at 718, `commit_primary` at 721 (record 839, lock
  842), `commit_secondaries` at 728 (record 865, lock 868-872).
- `read` (514-631): lock (547-549), records (590), data (600).
- Historical (reference only): 28947be fixed six defects a model of this crate found; e92ed06
  added the in-flight registry.

**Affected code paths**: `begin_with_isolation`, `read`, `prewrite`, `commit_primary`,
`commit_secondaries`, `rollback`.

**Suggested modeling approach**:
- Variables: the oracle; per key the lock, the set of records, the set of data versions; per
  transaction a program counter and its locals; a history of what each read answered.
- Actions: one per call of the oracle, the storage and the registries. The order in which
  secondaries are committed and the read set is validated is the map's, so it is left open.
- Granularity: as the code; no two storage calls in one action.

**Priority**: High
**Rationale**: every isolation claim of the crate rests on it.

### Scenario 2: Serializable validation against commits that do not take its mutex

**Mechanism**: a Serializable commit validates its read set, then takes `commit_ts`. Another
Serializable commit cannot fall between the two (the mutex). A ReadCommitted or RepeatableRead
commit can: it holds the key's lock and may already have a `commit_ts` below the validator's, but
its record is not there yet.

**Evidence**:
- 688-692: only `Serializable` locks `ssi_commit_lock`. 698-710: validation reads records only,
  never locks. 718: `commit_ts` is taken after validation.
- The crate's tests expect a Serializable commit to detect a write of a default-level
  transaction (`tests/isolation_levels.rs`: the phantom and the read-set tests write with
  `begin()`; `tests/model_findings.rs::a_rollback_record_does_not_hide_a_commit_from_ssi`).
- No document says that every writer must be Serializable for the level to hold. (D-3)

**Affected code paths**: `commit_registered`, `commit_secondaries`.

**Suggested modeling approach**: the mutex as a variable; validation one key an action; the
serialization graph over the committed transactions, checked for a cycle. One configuration with
every transaction Serializable (expected to hold), one with a writer at the default level.

**Priority**: High
**Rationale**: the strongest claim the crate makes.

### Scenario 3: a transaction that stops or unwinds between two steps

**Mechanism**: `commit` marks the transaction committed before it does anything (661), so that
`Drop` (900-908) does not roll back. If a step after that unwinds, nothing cleans up.

**Evidence**:
- What can panic inside: the oracle (`get_timestamp` answers a plain `u64`,
  `timestamp_oracle.rs:9`; the trait's document offers a consensus service or an oracle server),
  a custom `Storage`. (kovan's `pin` can too, when no thread ID is left: that one ends the process,
  since the transaction's own drop pins again. D-11)
- After such a panic inside `commit`: every lock taken stays, and nothing else removes a lock;
  the prewritten data stays; the active registration stays, so `gc_watermark` never passes
  `start_ts`; an in-flight registration stays, so `safe_read_ts` pins every later reader. (D-1)
- `Drop` rolls back only when `committed` is false, which is only before `commit`, when the
  transaction holds no lock: the cleanup of its own locks in `rollback` cannot be reached from
  `Drop`. The registration goes after that rollback (903, 905), so a storage that panics in it
  (`get_lock`, 883) leaves the registration. (D-1)
- `begin_with_isolation` registers under a bound (424-425) before the `Txn` exists (435): a panic
  of the oracle at 426 leaves an entry nobody owns. (D-2)
- A thread stopped for good inside `commit` leaves the same state without any panic; readers of
  its keys answer `LockConflict` and writers of them fail, for good.
- `PrimaryLockMissing` and `PrimaryLockMismatch` (817-826) exist for a lock someone else removed,
  so an embedder may resolve locks through the public `Storage`. The check at 818 and the record
  at 839 are two steps: safe only if the holder is known to be dead. The record and the removal of
  the primary's lock (842) are two steps too, one in Percolator: a primary that is still locked
  can be committed.

**Affected code paths**: `commit`, `commit_registered`, `rollback`, `Drop`,
`begin_with_isolation`.

**Suggested modeling approach**: a fault action that unwinds a transaction at any step where the
code calls out (bounded), followed by what `Drop` does; a resolver that follows Percolator's
rules on locks of dead transactions, and one that does not know whether the holder is dead.

**Priority**: High
**Rationale**: one failed call makes keys unusable for the life of the process.

### Scenario 4: garbage collection against begins, reads and commits

**Mechanism**: a watermark is computed by a walk that is not a snapshot, while transactions
register, take timestamps and leave.

**Evidence**:
- `begin_with_isolation` registers under `issued` (425), takes `start_ts` (426), registers again
  (427). `gc_watermark` loads `issued` before its walk (394-397).
- `gc_writes` (`storage.rs:215-227`) and `gc_data` (229-245) keep the latest commit at or below
  the watermark, and the data it names; `gc_data` is two critical sections.
- A transaction is unregistered after its last storage step (665, 905).
- `min_active_ts_bounded` (64-77) leaves out transactions older than a given age. What such a
  transaction then reads is `Ok(None)` for a key that has a value in its snapshot. (D-8)
- Rollback records above a key's latest commit are kept by every collection, and
  `get_latest_commit` walks them (`storage.rs:170-182`). (D-7)
- The latest record of a key is kept even when it is a Delete, and the key's entries in the two
  outer maps are never removed. (D-9)

**Affected code paths**: `begin_with_isolation`, `gc_watermark`, `min_active_ts`, `gc_writes`,
`gc_data`, `read`.

**Suggested modeling approach**: a collector that loads the bound, visits the registry one entry
at a time in any order, then collects each key's records and data in any order, `gc_data` in two
steps.

**Priority**: High
**Rationale**: a watermark too high destroys committed data.

### Scenario 5: external apply, the in-flight registry and the pinned horizon

**Mechanism**: a reader must not read at a timestamp above a commit that is not applied yet. The
writer registers before its `commit_ts` exists and leaves after its apply; the reader takes the
minimum over the registry by a validated walk and pins below it.

**Evidence**:
- `register` inserts, then advances the epoch (139-145); `min_ts` retries until an epoch is
  stable, else merges what it saw (160-184); `safe_read_ts` retries `SPIN_CAP` times, then pins
  at `m - 1` (347-382).
- `gc_watermark` does not look at the in-flight registry. Between `commit` returning and
  `mark_txn_applied`, the writer is in-flight and no longer active, a reader is pinned at `m - 1`,
  and the watermark can be above `m - 1`: the version that reader needs is collected. (D-4)
- An empty commit returns before the in-flight entry is removed (670-672), while the document
  says `commit` unregisters defensively (107-109). (D-5)

**Affected code paths**: `InflightWriteRegistry`, `safe_read_ts`, `mark_txn_applied`,
`commit_registered`, `gc_watermark`.

**Suggested modeling approach**: the registry and its epoch as variables, the walk one entry an
action, the retry bounds as constants (2 instead of 64, 1 instead of 40), a pinned reader that
is itself a registered transaction.

**Priority**: Medium
**Rationale**: only embedders use it; the consequence is a wrong read.

### Scenario 6: the lock table

**Mechanism**: `LockTable::try_lock` (`lock_table.rs:51-67`) claims the key with
`insert_if_absent`; when it finds a lock of its own transaction it writes the new lock with a
separate `insert`. Between the two the lock can be released and taken by another transaction,
which the `insert` then overwrites. (D-6)

**Evidence**: the same code is `InMemoryStorage::put_lock` (`storage.rs:120-136`). `unlock`
(`lock_table.rs:75`) removes whatever lock is there. The table is exported (`lib.rs:50`) and the
transaction protocol does not use it.

**Suggested modeling approach**: a small model of its own: users that lock, lock again and
unlock; claim, overwrite and removal one action each.

**Priority**: Medium
**Rationale**: public API; not reachable through `Txn`, whose keys are distinct and which locks
each once.

## 3. Modeling recommendations

### 3.1 Model

- **Timestamps**: the oracle as a counter, one step a timestamp; `issued` raised in a step of its
  own (12-16).
- **Begin**: load of the bound, registration, timestamp, `issued`, registration: five steps.
- **Reads** at the three levels: timestamp (ReadCommitted only), lock, records, data; the give-up
  possible at every look at a lock, since the backoff is pluggable.
- **Commit**: every step listed in Scenario 1, the mutex, the validation, the two failure paths,
  the rollback one step a call.
- **Faults**: unwinding at any step that calls the oracle or the storage; a transaction that takes
  no further step (every safety property is checked in every such state without an action).
- **Resolution**: an embedder's resolver over the public `Storage` trait.
- **Garbage collection** and its watermark; **the in-flight registry** and `safe_read_ts`.
- **The lock table**, in a module of its own.
- **How they interact**: a collector runs among begins, reads, prewrites and rollbacks; a pinned
  reader runs while a writer is between commit and apply and a collector runs.

### 3.2 Do not model

- **The maps' inside**: `insert`, `insert_if_absent`, `remove`, `get` of `HopscotchMap` are one
  step each, a walk yields every entry present for its whole length once. Those are the map's
  documented contract (`kovan-map/src/hopscotch.rs:1-22`), checked for that crate.
- **The outer map of records and data**: an entry is made once for a key and never removed
  (`storage.rs:142-155`), so a call is one critical section of the key's own mutex.
- **Memory orderings**: the model is sequentially consistent. The argument that happens-before
  goes through the oracle's read-modify-write chain is in `analysis-report.md`.
- **The number of looks and the sleeps of the backoff**: folded into "may give up at any look".
- **Bytes, keys as bytes, error texts, `Debug`**: sequential, no protocol content.
- **`u64` wrap of the oracle**: 584 years at one call a nanosecond (proved in the repository's
  Lean files).
- **Collision of random transaction IDs**: 122 random bits; IDs are distinct model values.
- **Several `KovanMVCC` over one `Storage`**: the mutex, the registries and `issued` belong to an
  instance (269, 265, 268). Two instances give neither serializability nor a watermark across
  them. A stated limit.

### 3.3 Fault model

| Fault | Effect in this system | Relevant to |
|-------|-----------------------|-------------|
| Thread interleaving | Any thread can be preempted between two calls of the oracle, the storage or a registry | baseline |
| A thread stops for good | Its transaction stays at the step it reached; others must stay correct | Scenarios 1, 3 |
| Unwinding inside a call | The oracle or a custom `Storage` panics; the caller catches it; `Drop` runs with `committed` as it is (661, 900-908) | Scenario 3 |
| A reader gives up | `BackoffAction::Abort` at any look (571) | Scenario 1 |
| A transaction dropped without commit | `Drop` rolls back (900-908) | Scenarios 1, 4 |
| A lock removed by another party | `PrimaryLockMissing`, `PrimaryLockMismatch` (817-826) | Scenario 3 |

### 3.4 Assumptions

- The oracle is linearizable: a timestamp asked for after another was answered is greater. The
  trait says "strictly increasing" (`timestamp_oracle.rs:6`).
- The storage's calls are atomic, as `InMemoryStorage`'s are.
- An embedder in external-apply mode registers a writer before it calls `commit` and marks it
  applied after its effects are visible (98-103).
- The storage starts empty, or the oracle starts above every timestamp in it: `with_storage`
  starts an oracle at 0 over whatever the storage holds (273-284). A stated limit.

## 4. Proposed extensions

| Extension | Variables | Purpose | Scope / Contract / Scenario |
|-----------|-----------|---------|------------|
| Versioned keys | `locks`, `records`, `data` | the protocol's shared state | Scenario 1 |
| Timestamps | `oracle`, `issued` | order, uniqueness, the watermark's bound | Scenarios 1, 4 |
| Transactions | `pc`, locals, `held`, `hist` | one step a call; what was read and answered | Scenarios 1 to 5 |
| Validation | `ssi`, the read set | serializability | Scenario 2 |
| Unwinding | `flag`, `panics` | what `Drop` cleans | Scenario 3 |
| Resolver | its own program counter | locks of dead holders | Scenario 3 |
| Collector | `active`, its walk and watermark | versions needed by a live reader | Scenario 4 |
| External apply | `inflight`, `epoch`, `applied`, the reader's horizon | pinned readers | Scenario 5 |
| Lock table | `table`, users | one holder a key | Scenario 6 |

## 5. Proposed invariants

| Invariant | Type | Description | Targets |
|-----------|------|-------------|---------|
| TsUnique | Safety | every timestamp handed out is greater than all before it | Scenario 1 |
| NoDirtyRead | Safety | a read answers only versions whose transaction reached its commit point, with `commit_ts` at or below the read's timestamp | Scenario 1 |
| SnapshotRead | Safety | a read answers the version with the greatest `commit_ts` at or below its timestamp, in every later state too | Scenario 1 |
| FirstCommitterWins | Safety | two committed transactions that wrote one key do not overlap in `[start_ts, commit_ts]` | Scenario 1 |
| NoLostUpdate | Safety | a committed transaction that read and wrote a key wrote the version right after the one it read | Scenario 1 |
| SerialOrder | Safety | the serialization graph of the committed transactions has no cycle | Scenario 2 |
| PrimaryDecides | Safety | no secondary has a commit record before the primary has one, and all name one `commit_ts` | Scenarios 1, 3 |
| AllOrNothing | Safety | a commit that answered `Ok` has every key's record; a transaction that ended otherwise has none | Scenarios 1, 3 |
| LockHeld | Safety | a transaction that holds a key's lock finds its own lock there until it removes it | Scenarios 1, 3 |
| DataPresent | Safety | a commit record a registered reader finds has its data | Scenario 4 |
| WatermarkSound | Safety | no registered transaction, nor one that begins later, reads below a watermark | Scenario 4 |
| HorizonSettled | Safety | every commit at or below the horizon `safe_read_ts` answered is applied | Scenario 5 |
| HorizonKept | Safety | the versions at a registered reader's pinned horizon are not collected | Scenario 5 (D-4) |
| NoOrphan | Safety (at rest) | when every transaction ended, no lock, no data of an aborted transaction and no registration is left | Scenarios 1, 3, 5 |
| OneHolder | Safety | of the users the lock table answered `Ok` for a key, and that did not unlock it, there is one | Scenario 6 |
| Ends | Liveness | a transaction whose thread keeps running ends | Scenario 1 |

## 6. Findings pending verification

### 6.1 Model-checkable

| ID | Description | Expected invariant violation | Scenario |
|----|-------------|----------------------------|------------|
| MC-1 | Can any interleaving of begins, reads, commits and rollbacks at the three levels give a dirty read, a read off its snapshot, a lost update, a half commit? | NoDirtyRead, SnapshotRead, FirstCommitterWins, NoLostUpdate, AllOrNothing | 1 |
| MC-2 | Are the committed transactions serializable when all are Serializable? | SerialOrder | 2 |
| MC-3 | Are they when a writer among them runs at a weaker level? | SerialOrder | 2 |
| MC-4 | What does a transaction that unwinds at each step leave behind? | NoOrphan | 3 |
| MC-5 | Does a transaction stopped or unwound at any step ever make another read a torn or uncommitted state? | SnapshotRead, NoDirtyRead | 3 |
| MC-6 | Can an embedder resolve the locks of a dead holder? Of a live one? | AllOrNothing, FirstCommitterWins | 3 |
| MC-7 | Can a watermark pass a transaction that begins, reads or commits during its walk? | WatermarkSound, DataPresent, SnapshotRead | 4 |
| MC-8 | Can `safe_read_ts` answer a horizon above a commit that is not applied? | HorizonSettled | 5 |
| MC-9 | Can the watermark pass the horizon a registered reader is pinned to? | HorizonKept | 5 |
| MC-10 | Can the lock table answer `Ok` to two transactions for one key? | OneHolder | 6 |

### 6.2 Defect ledger

| ID | Location | Trigger | Wrong behavior | Evidence | Category | Verification | Scenario | Known |
|----|----------|---------|----------------|----------|----------|--------------|----------|-------|
| D-1 | `percolator.rs:661`, `669-738`, `900-908` | The oracle or a custom storage panics inside `commit()`, and the panic is caught (or ends only that thread) | The locks taken stay for good: every later read of those keys answers `LockConflict`, every later write of them fails; the prewritten data stays; the active registration stays, so no watermark passes `start_ts` again; an in-flight registration stays | `committed` is set at 661 before any step; `Drop` skips the rollback at 902; only the holder removes a lock. In `Drop` itself `unregister` (905) comes after `rollback` (903): a panic in that rollback leaves the registration of a transaction that nobody committed | concurrency | MC | 3 | none |
| D-2 | `percolator.rs:424-427` | The oracle panics inside `begin()` | The entry registered at 424 has no owner and stays: no watermark passes its bound again | the `Txn` whose `Drop` would unregister it is built at 435 | low-level | MC | 3 | none |
| D-3 | `percolator.rs:688-710`, `718` | A ReadCommitted or RepeatableRead transaction commits a key a Serializable transaction read, and is between its `commit_ts` and its record when that one validates, or commits between that validation and its `commit_ts` | The Serializable transaction commits with a stale read; a third Serializable transaction can see the writer's version and not the validator's: the history has a cycle | only Serializable takes the mutex (688); validation reads records, not locks (698-710); `commit_ts` comes after (718); the crate's tests expect writes of default-level transactions to be detected | concurrency | MC | 2 | none |
| D-4 | `percolator.rs:393-398`, `347-382` | External apply: a collection runs with `gc_watermark()` after a writer's `commit()` returned and before `mark_txn_applied` | A registered reader pinned by `safe_read_ts` below that writer finds the version it needs collected and reads "no value" | the watermark is the minimum over the active registry only; its document says no active transaction reads below it | concurrency | MC | 5 | none |
| D-5 | `percolator.rs:670-672` | A transaction registered in-flight commits with nothing buffered | The in-flight entry stays: `safe_read_ts` pins every later reader below it for good | the early return skips 733-735; the document says commit unregisters (107-109, 221-224) | low-level | MC | 5 | none |
| D-6 | `lock_table.rs:51-67`, `storage.rs:120-136` | A transaction locks a key it holds again while its lock is released by another thread and taken by another transaction | Both transactions got `Ok`; the second one's lock is overwritten | `insert_if_absent` at 52, `insert` at 57 | concurrency | MC | 6 | none |
| D-7 | `storage.rs:215-227`, `170-182`; `percolator.rs:890-894` | Serializable transactions that fail validation on a key that is seldom or never committed, with collections running | Each leaves a Rollback record that no collection removes until a later commit of the key; memory and the time of every read of the key grow with them | `gc_writes` keeps everything above the latest commit; 0 removed when there is none; `get_latest_commit` walks them under the key's mutex | low-level | CR | 4 | none |
| D-8 | `percolator.rs:62-77`, `589-629` | A watermark from `min_active_ts_bounded` is used while a transaction older than `max_age` still reads | That transaction reads `Ok(None)` for keys that have a value in its snapshot; no error, no word in the documents | `read` answers `None` when no record is at or below its timestamp (629) | low-level | MC | 4 | none |
| D-9 | `storage.rs:142-155`, `184-197`, `215-245` | Keys are written, deleted and collected | A key once written is never forgotten: its Delete record and its entries in both outer maps stay | no code removes an entry of `writes` or `data`; `gc_writes` keeps the latest commit even when it is a Delete below the watermark | low-level | CR | 4 | none |
| D-10 | `percolator.rs:325-329`, `333-335`; `lib.rs:15` | Reading the documents | `mark_txn_applied` "No-op unless `external_apply`" unregisters always; `safe_read_ts` "after a single wait-free `is_empty` check" makes no such check; "The system uses a `LockTable`" does not | the code beside each | documentation | CR | - | none |
| D-11 | `percolator.rs:900-908`, `477`, `482`; `kovan-map/src/hopscotch.rs:553-558` | A transaction begun on one thread is committed or dropped on another that has no kovan thread ID, while all 65,536 are in use | The process aborts, where every other use of kovan on that thread is a panic the caller can catch; a transaction without a write or a read set stays registered instead | the first map operation panics in `pin`; its own maps are dropped while unwinding and pin again; without them nothing unregisters it | low-level | CR | 3 | none |

## 7. Reference pointers

- Audit trail: `analysis-report.md`.
- Key source: `percolator.rs:12-16` (timestamp), `23-88` (active registry), `113-194` (in-flight
  registry), `347-398` (horizon, watermark), `418-452` (begin), `514-631` (read), `660-738`
  (commit), `740-814` (prewrite), `816-874` (records), `876-908` (rollback, drop);
  `storage.rs:115-250`; `lock_table.rs:48-92`.
- Reference: Peng and Dabek, Large-scale Incremental Processing Using Distributed Transactions
  and Notifications (Percolator). Adya, Weak Consistency (the serialization graph).
- Hand-written model in this repository: `proofs/tla/mvcc`. Its README was read for the history
  of past defects; its modules were not read and nothing here is taken from them.
