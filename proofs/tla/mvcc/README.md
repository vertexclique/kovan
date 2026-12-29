# The multi-version concurrency control (`Mvcc.tla`, `Versions.tla`)

One family of [kovan's TLA+ models](../README.md), which says how to run them. Two models:
`Mvcc.tla` is the protocol, in which each call of the storage is one step, and `Versions.tla`
is the storage of one key at its own atomic steps, which shows that each of its calls takes
effect in one of them (`ReadsRight`, `ListIsStore`). The sections on the version store come
after the protocol's.

## What is transcribed from the code

`kovan-mvcc` (`kovan-mvcc/src/percolator.rs`, `storage.rs`, `timestamp_oracle.rs`) at the grain
of its atomic steps: the timestamp oracle, the three column families of `InMemoryStorage` (each
key's lock, its records by `commit_ts`, its data by `start_ts`), the two registries, the SSI
commit lock, and the transactions. Each process is one transaction running a fixed program
(`MC_Mvcc.tla`): its isolation level, its reads, writes and deletes in order, and its end, a
commit or a drop. Values are the writing transaction's id, and a setup transaction 0 committed
the keys a configuration seeds (start 1, commit 2).

- `begin_with_isolation` registers the transaction in `ActiveTxnRegistry` under the instance's
  greatest timestamp taken so far (`issued`, a bound below every later one), takes `start_ts` from
  the oracle, `counter.fetch_add(1) + 1` (recording it in `issued`), and registers it again under
  `start_ts`, the entry replaced.
- `write` and `delete` only buffer; the first key written is the primary. A read of a buffered
  key answers the buffer.
- `read` takes `read_ts` (a fresh timestamp under ReadCommitted, `start_ts` otherwise) and loads
  the key's lock. For a lock of a transaction that started at or before `read_ts` it backs off and
  looks again, or gives up and answers `Err(LockConflict)` (`BackoffAction::Abort`). Otherwise it
  loads the latest Put or Delete record at or before `read_ts` (`get_latest_commit`), then the
  data at the `start_ts` that record names (`get_data`); data that is gone is
  `Err(StorageError)`. A Serializable read puts the key in its read set on every path.
- `commit` prewrites. Pass 1 takes each key's lock in
  sorted order with `insert_if_absent` (another transaction's lock is a `LockConflict`). Pass 2
  loads each key's latest record of any kind and rejects a Rollback record or a commit at or
  after `start_ts`. Pass 3 writes the data at `start_ts`. A failed pass releases the locks it
  took, one `delete_lock` each, and `commit` calls `rollback`. A Serializable transaction then
  takes `ssi_commit_lock` and validates its read set: a key whose latest Put or Delete
  (`get_latest_commit`) is after `start_ts` fails it (`SerializationFailure`) and `rollback` runs.
  Then `commit_ts`
  from the oracle. `commit_primary` loads the primary's lock, writes its record, deletes its lock;
  `commit_secondaries` writes each other key's record and deletes its lock if it is still the
  transaction's, in the buffer's order (any order here). The guard is dropped at the return,
  and once the commit or its rollback is done `commit` unregisters from `ActiveTxnRegistry`.
- `rollback` unregisters the writer from `InflightWriteRegistry` and, for each buffered key whose
  lock is its own, deletes the lock, deletes the data at `start_ts`, then writes a Rollback record
  at `start_ts`. `Drop` of a transaction not committed calls `rollback`, then unregisters it.
- External-apply mode (`set_external_apply`): the embedder registers each writer in flight at its
  first write (`InflightWriteRegistry::register`: the insert, then the `insert_epoch` fetch-add),
  commit leaves it registered, and the embedder unregisters it with `mark_txn_applied` after its
  own apply. A process of its own calls `safe_read_ts(oracle_now)` with a fresh `oracle_now`.
  `min_ts` loads the epoch, walks the registry, loads the epoch again, and merges an unstable pass
  into the least value seen, answering that after `SCAN_RETRIES` passes. `safe_read_ts` answers
  `oracle_now` when no writer is at or below it, spins and calls `min_ts` again below the cap, and
  past it answers `min(oracle_now, m.saturating_sub(1))`.
- Garbage collection: the crate never calls `gc_writes` or `gc_data` itself. A process of its own
  runs them as an embedder would, for each key or passing one over, with the watermark from
  `KovanMVCC::gc_watermark` (`Watermark = "registry"`: `issued` loaded as a bound, then the walk
  of `ActiveTxnRegistry`, the least of the two) or with any watermark at or below every timestamp
  a live transaction reads at (`"sound"`, an embedder that computes it right). `gc_writes` keeps
  the latest Put or Delete at or below the watermark and every record above it; `gc_data` keeps
  the data that commit names and every version above it.

Every call into a `kovan_map` map is one step: the `HopscotchMap`s of the locks, of the keys'
chains and of the two registries. The [hopscotch](../hopscotch/README.md) family proves each of
these calls linearizable. A walk of a map (`min_active_ts`, `min_ts`) is two steps, its start and
its end, and yields every entry present for its whole length and any of those present at some
moment of it, which is what that family's `WalkExact` proves. Each version-chain call
(`put_write`, `get_latest_write`, `get_latest_commit`, `put_data`, `get_data`, `delete_data`,
`gc_writes`, `gc_data`) is one step here. The chain takes no lock, so that is a claim of its
own: `Versions.tla` (below) takes each call apart into its loads and exchanges and checks
that every answer is one the chain gave at a moment of the call, for the calls the protocol
makes (`VS_protocol`) and for calls in any order. A read is two of these steps, the record
and then its data (`RW`, `RD`), as `read_committed` loads them. The map's entry for a key is
made once (`insert_if_absent`; the loser frees its own chain) and never removed, so a lookup
that finds no entry is one that finds an empty chain. A record is `[ts, st, kind]`, and one
put at a timestamp already there is the one every read finds from then on.

What is left out or folded, and why it changes nothing:

- Memory orderings. The model is sequentially consistent, as every model here. kovan-mvcc's own
  atomics are the oracle's `SeqCst` fetch-add and the epoch's `Release` fetch-add and `Acquire`
  loads, and those of the version chain (`versions.rs`, each with its reason beside it);
  everything else goes through `kovan_map`, whose families and tests cover its orderings, and
  the `parking_lot` mutex of the Serializable commit. The chain's orderings are run, not
  proved: CI's Miri run (`.github/workflows/miri.sh`) runs the chain's unit tests and
  `tests/version_store.rs`, whose threaded tests go under its weak-memory emulation, and
  `tests/shuttle_versions.rs` runs the store's programs under shuttle, which schedules at every
  atomic operation and is sequentially consistent. `tests/shuttle_lock_table.rs` races
  `LockTable::try_lock`, whose `insert_if_absent` logic `put_lock` copies. The native tests
  (`tests/concurrent_stress.rs`, `tests/stress_bank.rs`, `tests/minimal_bank.rs` and the
  others) run the protocol on threads.
- The backoff's count is folded: a read that meets a lock may look again or give up at any look.
  The code gives up at its ninth look (`DefaultBackoff`; the Lean proof checks the schedule), and
  every behaviour of the code is one of the model's: a give-up at an earlier look is the code's
  ninth look with the looks between, steps of the reader alone that change nothing, taken in a
  row. The model has more behaviours (a read that waits longer), so a passing check covers the
  code, and every `BackoffStrategy` an embedder installs with `set_backoff`.
- `SPIN_CAP` (40) and `SCAN_RETRIES` (64) are 1 and 2 here. A spin and an unstable pass only read
  shared state, so the code's further spins and passes, taken in a row with nothing else moving,
  end as the model's last one does; a cap the model reaches sooner than the code only adds
  behaviours. `safe_read_ts`'s PAUSE loop is its own thread's work.
- Timestamps are counted without wrapping. The Lean proof (`proofs/lean/Kovan/Mvcc.lean`) shows
  the oracle answers `c + k + 1`, increasing, until the counter reaches `u64::MAX`, and what comes
  after.
- Transaction ids (`Uuid::new_v4().as_u128()`) are the process ids: distinct, as two random
  122-bit ids are but for a chance the model does not take. `short_value` is always `None` in the
  code. `LockInfo::primary_key` is never read by anything in the crate (no transaction resolves
  another's lock), so the model leaves it out.
- A read finding its own lock (`percolator.rs:551`) and `put_lock` finding its own lock
  (`storage.rs:197`) are unreachable: `commit` consumes the `Txn`, so no read follows a prewrite,
  and pass 1 locks each key once. Both are transcribed and never taken. `commit_primary`'s
  `PrimaryLockMissing` and `PrimaryLockMismatch` are unreachable too, since no thread deletes a
  lock that is not its own (`PrimaryHeld` checks it).
- After a failed prewrite, `rollback`'s `get_lock` of each key finds no lock of its own (the
  prewrite released each one it took), and after a drop none was taken: those loads change
  nothing and are left out. A registry's `register` and `unregister` steps are left out where no
  thread reads that registry (no GC, no `safe_read_ts` caller), and outside external-apply mode
  `inflight_writes.unregister` removes an entry no one made.
- Not modelled: `min_active_ts_bounded`, which leaves transactions older than `max_age` out of
  the watermark on purpose (their reads are not protected); `len` and `is_empty`; the walk of
  `scan_write_keys` (the GC takes each key or passes it over, which covers any subset a walk
  yields); `MockTimestampOracle::set`, a test hook that can move the counter back; `Storage`
  implementations other than `InMemoryStorage`; an embedder that registers writers outside
  external-apply mode. Each transaction's operations run in program order on one thread.

## Properties

Every check made at the step it is about is recorded in `errs`; each of these invariants says one
kind of check never failed.

- `TsIncreasing`: every timestamp the oracle hands out is greater than every one it handed out
  before, so no two are equal.
- `SnapshotRead`: a read that answers from the version chain answers the value of the latest
  version committed at or before its read timestamp (`start_ts`, or ReadCommitted's fresh one),
  None for a Delete or no version. The latest version is that of the transaction with the
  greatest `commit_ts` at or below the read timestamp among those that wrote the key; each such
  transaction took its `commit_ts` before the read took its timestamp, and in the code every
  transaction that takes one commits.
- `NoDirtyRead`: no read answers a value whose transaction had not committed at or before the
  read's timestamp.
- `VersionData`: the version a read finds still has its data.
- `GiveUpSound`: a read that gives up answers no value: `Err(LockConflict)`, never a None the
  snapshot may contradict.
- `SerialReads`: a Serializable transaction that takes its `commit_ts` read no key another
  Serializable transaction committed after its `start_ts`. With the snapshot reads of the
  read-only Serializable transactions (which validate nothing: `commit` returns before the
  validation when nothing was written), this makes the Serializable transactions serializable in
  timestamp order.
- `WatermarkSound`: a GC watermark from `gc_watermark` is at or below every timestamp a live
  transaction (begun, not yet committing or dropped) reads at.
- `SafeReadTs`: `safe_read_ts` never answers a horizon at or above the `commit_ts` of a writer
  whose external apply has not finished (`mark_txn_applied` has not returned).
- `FirstCommitterWins`: two transactions that overlap in time (each `start_ts` below the other's
  `commit_ts`) and write a common key do not both commit (write their primary's record).
- `PrimaryDecides`: a secondary's commit record exists only once its primary's does.
- `AllOrNothing`: a finished transaction committed every key it wrote, or none, and it committed
  exactly when it took a `commit_ts`.
- `PrimaryHeld`: `commit_primary` always finds the primary's lock its own.
- `NoLeak`: when every thread is done, no lock is left, no data of a transaction that did not
  commit, both registries are empty and the SSI lock is free. Records stay, Rollback records too:
  the crate never collects them itself.
- `Termination` (under `FairSpec`, every thread's steps taken fairly): every transaction, GC pass
  and `safe_read_ts` call ends. `LocksReleased` (the same): every lock is released.
- `ReadersEnd` (under `ReadersSpec`: only the read-only transactions and the `safe_read_ts`
  caller are scheduled fairly, and a writer may stop anywhere, holding its locks or its
  registration): every reader and every `safe_read_ts` call ends, as the code documents. A read
  backs off and gives up; `safe_read_ts` pins below a writer past its cap.

## What TLC found, and the fixes

TLC broke six properties on the code before this fix, each now a passing configuration with the
old rule kept as a mutation that breaks it again (`kovan-mvcc/tests/model_findings.rs` has a test
for each that fails on the old rule):

- The give-up (`MV_give_up`; `giveup_answers_none`, `GiveUpSound`): a read that kept meeting a
  lock gave up and answered None, the answer for a key that holds no value, though the lock's
  holder could commit into the read's snapshot. `read` now returns
  `Result<Option<Vec<u8>>, MvccError>` and answers `Err(LockConflict)`; the backoff strategy the
  caller sets decides how long it waits.
- The SSI validation (`MV_ssi_rollback`; `ssi_latest_record`, `SerialReads`): it read each key's
  latest record, and a Rollback record above a commit hid the commit, letting two Serializable
  transactions that each read what the other wrote both commit. It reads the latest commit now
  (`get_latest_commit`); the Lean proof's `ssiFails_exact` shows that check exact.
- `gc_writes` (`MV_gc_rollback`; `gc_keeps_latest_record`, `SnapshotRead`): it kept the latest
  record at or below the watermark, of any kind, so a kept Rollback record took the commit under
  it. It keeps the latest commit now (Lean: `gcWrites_keeps_reads`, `gcWrites_keeps_prewrite`).
- `gc_data` (`MV_gc_data`; `gc_keeps_latest_data`, `VersionData`): it kept the latest data at or
  below the watermark, so a prewrite not yet committed took the committed version's data under it.
  It keeps the data the latest commit names now (Lean: `gcData_keeps_reads`).
- The watermark (`MV_watermark`, `MV_watermark_read`; `register_after_ts` and `walk_only`,
  `WatermarkSound`): `begin` took `start_ts` and only then registered, and `min_active_ts`'s walk
  may miss an entry inserted during it, so a GC could take a later transaction's `start_ts` as the
  watermark and collect versions an earlier one reads. Now `begin` registers first, under a bound
  at most its `start_ts`, and `gc_watermark` bounds the walk by `issued` loaded before it: a
  transaction the walk misses registered after it began, and its `start_ts` is above the bound.
- The unregister order (`MV_inert_unregister_first`, expected to pass): `commit` unregistered at
  its start and `Drop` before its rollback, so a watermark could pass a prewrite. With the GC
  passes fixed no property tells the two orders apart; they unregister at the end now all the same,
  as `gc_watermark`'s doc promises.

Where the code and its docs disagreed, now fixed: `lib.rs` says which isolation level gives
snapshot isolation (`begin()` gives ReadCommitted); `InflightWriteRegistry::register` keeps the
first `start_ts`, as its doc says (`insert_if_absent`); `set_external_apply`'s doc names
`mark_txn_applied`, and the `inflight_writes` field's says the embedder registers. Left as they are:
the epoch validation of `min_ts`, whose comment gives a relocation as its reason where
`HopscotchMap::iter`'s contract (which the hopscotch family checks) already yields an entry present
for the whole walk (`MV_inert_epoch_ignored` passes: it is harmless); `LockTable`, exported as the
lock manager but unused by the protocol, which takes its locks with `InMemoryStorage::put_lock`;
and `LockInfo::primary_key`, which nothing reads.

## Mutations and witnesses

Each mutation puts back one wrong rule and lists its property first, the others after it, so that
TLC, which stops at the first state that breaks any of them, names the one the mutation is for.
`lock_get_then_insert` is checked against `FirstCommitterWins` and, in a second configuration,
against `PrimaryHeld` alone. The liveness mutations check their temporal property alone.
The six that put back the code before the fixes are named in the section above.

| configuration | the wrong rule | expected |
|---|---|---|
| `MV_mut_oracle_load_store` | `get_timestamp` as a load and a store of the counter, at begin | `TsIncreasing` broken |
| `MV_mut_read_ignores_lock` | a read goes to the write column without loading the key's lock | `SnapshotRead` broken |
| `MV_mut_read_data_column` | a read answers the latest data at or below its timestamp, without the write column | `NoDirtyRead` broken |
| `MV_mut_rollback_deletes_range` | rollback's `delete_data` drops every version at or below its `start_ts` | `VersionData` broken |
| `MV_mut_skip_newer_commit` | pass 2 rejects a Rollback record only, not a commit at or after `start_ts` | `FirstCommitterWins` broken |
| `MV_mut_check_before_lock` | pass 2 runs before pass 1 | `FirstCommitterWins` broken |
| `MV_mut_lock_get_then_insert` | `put_lock` as a get, then an insert | `FirstCommitterWins` broken |
| `MV_mut_lock_get_then_insert_primary` | the same | `PrimaryHeld` broken |
| `MV_mut_secondaries_first` | commit writes the secondaries' records before the primary's | `PrimaryDecides` broken |
| `MV_mut_validate_after_primary` | the SSI validation runs after the primary committed | `AllOrNothing` broken |
| `MV_mut_no_ssi_lock` | Serializable transactions validate and commit without `ssi_commit_lock` | `SerialReads` broken |
| `MV_mut_rollback_keeps_data` | rollback leaves the data at `start_ts` | `NoLeak` broken |
| `MV_mut_ext_commit_unregisters` | commit unregisters the writer in external-apply mode too | `SafeReadTs` broken |
| `MV_mut_cap_returns_now` | past the spin cap `safe_read_ts` answers `oracle_now` | `SafeReadTs` broken |
| `MV_mut_ssi_lock_kept` | a failed validation returns without dropping the SSI guard | `Termination` broken |
| `MV_mut_secondary_keeps_lock` | `commit_secondaries` writes the record and leaves the lock | `LocksReleased` broken |
| `MV_mut_read_waits` | a read that meets a lock looks again until it is gone, never giving up | `ReadersEnd` broken |
| `MV_mut_spin_unbounded` | `safe_read_ts` spins with no cap while a writer is at or below `oracle_now` | `ReadersEnd` broken |
| `MV_mut_giveup_answers_none` | a read whose backoff gives up answers None | `GiveUpSound` broken |
| `MV_mut_ssi_latest_record` | the SSI validation reads each key's latest record, a Rollback record too | `SerialReads` broken |
| `MV_mut_gc_keeps_latest_record` | `gc_writes` keeps the latest record of any kind | `SnapshotRead` broken |
| `MV_mut_gc_keeps_latest_data` | `gc_data` keeps the latest data of any kind | `VersionData` broken |
| `MV_mut_register_after_ts` | `begin` takes `start_ts`, then registers it | `WatermarkSound` broken |
| `MV_mut_walk_only` | the watermark is `min_active_ts`'s walk alone, with no bound | `WatermarkSound` broken |

Not every plausible wrong rule has an effect any thread can see, and three have configurations of
their own, expected to pass (`MV_inert_*`, not the code). Writing the secondaries' records first
breaks only `PrimaryDecides`: a reader waits on each key's own lock, and nothing in the crate reads
a primary to decide a secondary, so no read tells the two orders apart
(`MV_inert_secondaries_first`, every other safety property at `MV_si`'s size). The epoch of
`min_ts` bumped before the insert, with every pass trusted without its second load, breaks nothing
either (`MV_inert_epoch_ignored`), for the reason above; nor does unregistering at the start of
`commit` (`MV_inert_unregister_first`), now that both GC passes keep what a read needs.

The witnesses each claim a case never happens, so their counterexamples show the passing
configurations reach it: a read finds a lock of a transaction that started before it
(`MV_wit_sight`, `NoSightW`) and one whose primary already committed (`MV_wit_half_read`,
`NoHalfReadW`); a read meets a version older than the key's latest commit (`MV_wit_old_version`,
`NoOldVersionW`), and a ReadCommitted read one committed after its transaction began
(`MV_wit_fresh_rc`, `NoFreshRcW`); a prewrite finds another lock (`MV_wit_lock_conflict`,
`NoLockConflictW`), a commit at or after its start (`MV_wit_write_conflict`, `NoWriteConflictW`)
and a Rollback record at or after it (`MV_wit_rollback_reject`, `NoRollbackRejectW`); an SSI
validation fails (`MV_wit_ssi_fail`, `NoSsiFailW`); a primary commits while a secondary is still
locked (`MV_wit_half_commit`, `NoHalfCommitW`); `safe_read_ts` pins below `oracle_now`
(`MV_wit_pin`, `NoPinW`), answers `oracle_now` after spinning (`MV_wit_drain`, `NoDrainW`), and a
`min_ts` pass sees the epoch move (`MV_wit_unstable`, `NoUnstableW`).

## Configurations

Each transaction's program is its isolation level (RR Repeatable Read, RC ReadCommitted, SER
Serializable), its operations (`r1` reads key 1, `w1` writes it, `d1` deletes it) and its end, a
commit unless marked drop. The configurations with a `safe_read_ts` caller run in external-apply
mode with `SPIN_CAP` 1 and `SCAN_RETRIES` 2.

| configuration | transactions | other threads | seeded | checks |
|---|---|---|---|---|
| `MV_si` | RR `w1 w2`; RR `w2 w1`; RR `r1 r2`; RR `r2 r1` | | 1 | the safety properties but `GiveUpSound`, `WatermarkSound`, `SafeReadTs` |
| `MV_rc` | RR `w1 w2`; RC `r1 r2 r1`; RR `d1 w2 d2` | | 1, 2 | the same |
| `MV_rw` | RR `r1 w1 r1`; RR `r1 w1`; RR `w2 w1`, drop; RC `r1 r2 w2` | | 1 | the same |
| `MV_ser` | SER `r1 w2`; SER `r2 w1`; RR `r1 r2 w1`; SER `r2 r1` | | 1, 2 | the same |
| `MV_ext` | RR `w1`; RR `w2 w1`; RR `w2`, drop | `safe_read_ts`, one call | 1 | the same and `SafeReadTs` |
| `MV_live` | RR `w1 w2`; SER `r1 w2`; RC `r2` | | 1, 2 | `MV_si`'s; `Termination`, `LocksReleased` under `FairSpec` |
| `MV_live_ext` | RR `w1`; RR `w2 w1` | `safe_read_ts`, one call | 1 | `MV_ext`'s; `Termination`, `LocksReleased` under `FairSpec` |
| `MV_live_readers` | RR `w2 w1`; RR `r1 r2` | `safe_read_ts`, one call | 1 | `MV_ext`'s; `ReadersEnd` under `ReadersSpec` |
| `MV_inert_secondaries_first` | `MV_si`'s, with `secondaries_first` | | 1 | `MV_si`'s but `PrimaryDecides` |
| `MV_inert_epoch_ignored` | RR `w1`; RR `w2 w1`, with `epoch_ignored` | `safe_read_ts`, two calls | 1 | `MV_ext`'s |
| `MV_give_up` | RR `w1`; RR `r1` | | 1 | the read properties, `GiveUpSound` among them |
| `MV_ssi_rollback` | SER `r1 w2`; SER `r2 w1`; SER `r3 w1`; RR `w3` | | none | the same, `SerialReads` among them |
| `MV_gc_rollback` | SER `r2 w1`; RR `w2`; RR `r1` | GC, a sound watermark, one pass | 1 | the same |
| `MV_gc_data` | RR `w1`; RR `r1` | GC, a sound watermark, one pass | 1 | the same |
| `MV_watermark` | RR `r1`; RR `r1` | GC, `gc_watermark`, one pass | 1 | the same |
| `MV_watermark_read` | RR `r1`; RR `r1`; RR `w1` | GC, `gc_watermark`, one pass | 1 | the same |
| `MV_inert_unregister_first` | `MV_gc_data`'s, with `unregister_first` | GC, a sound watermark, one pass | 1 | the same |

The mutations and witnesses run on smaller programs, so their traces stay short: RR `w1 w2`, RR
`w2 w1` and RR `r1 r2` (key 1 seeded) for most; `MV_ser`'s first three transactions for
`no_ssi_lock`, `rollback_keeps_data`, `rollback_deletes_range` and two witnesses; `MV_live_ext`'s
for `ext_commit_unregisters`, `cap_returns_now` and the external witnesses; `MV_live_readers`' for `read_waits` and `spin_unbounded`; SER `r1 w2 w3` and RR `w1`
for `validate_after_primary`; SER `r1 w2`, RR `w1` and SER `w3` for `ssi_lock_kept`; RR `w1 w2`
and RR `r2` for `secondary_keeps_lock`. The six mutations of the fixes run the programs of the six
configurations above they guard. `MV_inert_secondaries_first` reaches exactly as many states
as `MV_si`; the same rule breaks `PrimaryDecides` in `MV_mut_secondaries_first`, so it is in
effect.

## The version store: what is transcribed

One key's chain at the grain of its atomic steps, two to four threads that each run a fixed list of
calls (`MC_Versions.tla`), and kovan's reclamation as its rule.

A chain is three words: the head of the list of records (newest `commit_ts` first), the head of the
list of data (newest `start_ts` first) and the floor, the greatest `commit_ts` a collection of the
records kept. A version is one node with a link for each list, a state word that says which lists it
is in and what its record is, and a jump to an older record.

- `put_data` puts a node in the data list. `put_write` of a Put finds that node at the list's head,
  claims it (a compare-exchange of its state, which succeeds once in a version's life) and puts it
  in the records list too, so a committed Put is one allocation and a read finds the value beside
  the record. A Delete, a Rollback record, and a Put whose data is not at the head get a node of
  their own.
- A link word is a pointer and one flag, FROZEN, which no compare-exchange replaces. `delete_data`
  freezes the version's data link, and the version is gone from there on; then it takes the node off
  the list. `put_data` over a version of the same `start_ts` freezes that link naming the new
  version, in one compare-exchange. A walk of the data that meets a frozen link takes the node off
  and goes on.
- A record goes in front of one that has its `commit_ts`, and every walk stops at the first.
- A record put at the head gets a jump by the skew-binary rule (Myers), so a walk to an old version
  is a logarithm of the chain's length. A walk jumps only to a version above both its bound and the
  floor, which it loads after the head: what a collection cut before the walk is never read.
- `gc_writes` raises the floor, cuts the list with one compare-exchange of the kept record's link to
  null, then takes the nodes behind the cut in order: each one's link swapped for null and frozen,
  the node released. A put behind the cut lands before the swap reaches its place and goes with the
  rest, or fails and starts over. `gc_data` does the same behind the data of the commit it keeps.
- A node is retired by whoever took it out of the last list it was in (`release`).
- A read that asks for a commit passes over Rollback records, and is made again until two walks in a
  row end alike.

Beside the lists the model keeps the store as its callers see it: the records by `commit_ts` and the
data by `start_ts`, two sets that change in one step, where a call takes effect. Each read collects
the answers they give from its first step to its last.

Reclamation is kovan's contract: a load through the guard protects every node allocated and not
retired by then, until the guard is dropped (the era the guard published covers their births).
Reading a retired node that is not protected so is an error. A retired node is never handed out
again, so no such read goes unnoticed. The [reclaim](../reclaim/README.md) family checks kovan's
side of it.

`Contract` limits the calls to what the crate promises: a read is at or above every watermark used
and begins when every commit at or below its timestamp is there, a collection begins when every
transaction that started before its watermark is done. Without it the calls are what safe code can
make of the public `Storage`: any thread, any timestamp, any order.

What is left out or folded:

- Memory orderings, as in every model here.
- The map from the key to its chain is one step, and a chain is never taken out of it.
- A node's own fields are written before the compare-exchange that publishes it, in the step of that
  exchange. A walk's comparison with a node's timestamp belongs to the step that loads its link.
- `scan_write_keys` (a look at each chain's head) and the drop of the storage, which nobody races.
- Timestamps are small numbers; a walk whose bound would go below 0 ends there.

## The version store: properties

- `NoFreedRead`: no thread reads a version that was retired before its guard could protect it.
- `RetiredOnce`, `RetiredUnreachable`: no version is retired twice, and what a list's head leads to
  is not retired.
- `ListIsStore`: the two lists hold exactly what the calls that took effect put there and did not
  remove, each node once, in descending order. A put is missing from its list only when a collection
  that kept a newer version ran beside it.
- `ReadsRight`: every answer of `get_latest_write`, `get_latest_commit`, `get_data` and
  `read_committed` is one the store gave at some moment of the call: what was put before it began is
  seen, what was removed before is not. The data a collection takes off the list is removed once
  that collection has returned: a second one that keeps a newer version can return before it.
- `CutAtCommit`: a collection keeps a commit at or below its watermark.
- `DataKept`, `AheadOfCuts` (with `Contract`): a read at or above every watermark that finds a Put
  finds its value, and is never behind a cut.
- `NoLeak`: when every thread is done, each node is in the lists its state says, a deleted one in
  none, and a node in neither was retired.
- `Termination` (under `FairSpec`): every call ends when every thread runs. `CallsEnd` (under
  `AloneSpec`: only the first thread is scheduled fairly, every other one may stop anywhere, in the
  middle of a deletion or a collection): its calls end.
- `Enough`: the configuration has the nodes its program needs.

## The version store: mutations and witnesses

| configuration | the wrong rule | expected |
|---|---|---|
| `VS_mut_unlink_without_mark` | `delete_data` takes the node off the list and freezes nothing | `ListIsStore` broken |
| `VS_mut_insert_ignores_mark` | an insert's compare-exchange looks at the pointer and not at the flag | `ListIsStore` broken |
| `VS_mut_claim_without_check` | `put_write` takes the version at the data list's head whatever its state is | `ListIsStore` broken |
| `VS_mut_retire_before_unlink` | `delete_data` releases the node, then takes it off the list | `NoFreedRead` broken |
| `VS_mut_jump_ignores_floor` | a walk jumps wherever the target is above its bound | `NoFreedRead` broken |
| `VS_mut_floor_kept_across_restart` | a walk that starts over keeps the floor it loaded | `NoFreedRead` broken |
| `VS_mut_floor_after_release` | a collection raises the floor when it is done | `NoFreedRead` broken |
| `VS_mut_push_ignores_floor` | a put at the head reads its predecessor's jump target wherever it is | `NoFreedRead` broken |
| `VS_mut_freeze_keeps_link` | a collection sets the flag and leaves the pointer | `NoFreedRead` broken |
| `VS_mut_release_ignores_other_list` | a node is retired when it leaves either list | `NoFreedRead` broken |
| `VS_mut_cut_past_watermark` | a collection keeps the newest commit there is, whatever the watermark | `ReadsRight` broken |
| `VS_mut_cut_past_watermark_data` | the same of the data alone | `DataKept` broken |
| `VS_mut_claim_again` | `put_write` takes a version whose record was collected, and writes its fields again | `ReadsRight` broken |
| `VS_mut_replace_in_two_steps` | `put_data` over a version puts the new one in front, then deletes the old one | `ReadsRight` broken |
| `VS_mut_value_not_checked` | a read takes the value beside the record without a look at its data link | `ReadsRight` broken |
| `VS_mut_rollback_hides_one` | a walk that passes over a Rollback record goes on at the next node, which can be the commit it replaced | `ReadsRight` broken |
| `VS_mut_rollback_passed_once` | a read that passed over a Rollback record answers after one walk | `ReadsRight` broken |
| `VS_mut_rollback_end_alone` | it answers when two walks end at the same version, whatever they passed over | `ReadsRight` broken |
| `VS_mut_rollback_jumped_over` | a walk leaves a Rollback record it passes over by the record's jump | `ReadsRight` broken |
| `VS_mut_cut_without_freeze` | a collection releases the nodes behind the cut and leaves their links as they are | `NoLeak` broken |
| `VS_mut_unlink_not_finished` | `delete_data` leaves a node whose unlink failed on the list | `NoLeak` broken |
| `VS_mut_frozen_waited_for` | a walk that meets a frozen link starts over until the node is off the list | `CallsEnd` broken |

The witnesses: a walk takes another thread's deleted version off the list (`VS_wit_help`,
`NoHelpW`); a claim finds the version gone, or another record's (`VS_wit_lost_claim`,
`NoLostClaimW`); a put lands behind a cut before the freeze reaches it, a record
(`VS_wit_late_record`, `NoLateRecordW`) and a data version (`VS_wit_late_data`, `NoLateDataW`), or
finds its place frozen (`VS_wit_place_gone`, `NoPlaceGoneW`); a read behind a cut finds the end of
the list (`VS_wit_end_at_cut`, `NoEndAtCutW`); a walk leaves a jump that leads below the floor
(`VS_wit_floor`, `NoFloorW`); a collection finds the kept commit's version gone from the data list
(`VS_wit_walk_for_cut`, `NoWalkForCutW`), or the record it keeps behind another's cut
(`VS_wit_cut_under_cut`, `NoCutUnderCutW`); a read finds the version beside its record deleted or
replaced (`VS_wit_aside`, `NoAsideW`); a new head's jump goes past two jumps (`VS_wit_long_jump`,
`NoLongJumpW`).

## The version store: configurations

Each thread's calls: `D3` puts data at `start_ts` 3, `d3` deletes it, `P5:3` puts a Put's record at
`commit_ts` 5 that names `start_ts` 3, `X8` a Delete's at 8, `R6` a Rollback's at 6; `W5` reads the
latest record at or below 5, `C5` the latest commit, `V5` its value (`read_committed`), `G3` the
data at 3; `gw5` and `gd5` collect records and data at watermark 5. The seed's versions are named by
their `commit_ts`, Puts unless marked. "All" is every safety property but `DataKept` and
`AheadOfCuts`, which need the contract.

| configuration | calls, a thread each | seed | checks |
|---|---|---|---|
| `VS_protocol` | `D3 P5:3 D6 d6 X8 D9 P11:9`; `gw5 gd5 gw9 gd9`; `V4 V9`; `V6 V12`, under `Contract` | 2 | all, `DataKept`, `AheadOfCuts` |
| `VS_below` | `D3 P5:3`; `gw6 gd6`; `V4`; `V5` | 2 | all |
| `VS_below_data` | `D3 P5:3`; `gd6 gw6`; `G1`; `G3` | 2 | all |
| `VS_order` | `X4 X8`; `X5`; `gw6`; `C5` | 2, 6 | all |
| `VS_data` | `D4 d8`; `d5`; `gd6`; `G4` | 2, 6, data 8 | all |
| `VS_data_two` | `D7`; `d8`; `d5`; `G5` | the same | all |
| `VS_claim` | `D3 P5:3`; `d3 P6:3`; `gw6 gd6`; `V5` | 2 | all |
| `VS_claim_again` | `P5:3 X8 gw9`; `P6:3`; `W7 W9` | 2, data 3 | all |
| `VS_replace` | `D5 d5`; `D5`; `G5 V6` | 2, 6 | all |
| `VS_replace_cut` | `D5`; `D5`; `gd7 gw7`; `V6` | 2, 6 | all |
| `VS_collections` | `gw5 gd5`; `gw8 gd8`; `V3 V9` | 2, 4, 6, 8 | all |
| `VS_put_under` | `gw5`; `gw8`; `X3`; `W3` | 2, 4, 6, 8 | all |
| `VS_put_data_under` | `gd5`; `gd8`; `D2`; `G1` | 2, 4, 6, 8 | all |
| `VS_jumps` | `X16 X18 X20`; `gw9 gw15`; `W3 W13` | Deletes 2 to 14 | all |
| `VS_far` | `X8 X10`; `gw5 gw11`; `X1 W1` | Deletes 2, 4, 6 | all |
| `VS_plain` | the same, with no jumps | the same | all |
| `VS_equal` | `R6 X6`; `gw7 gw7`; `C7`; `W6` | 2, 6 | all |
| `VS_rollback` | `X7 X5`; `C8 V7`; `gw8` | 2, Rollback 6 | all |
| `VS_twice` | `X5 R6 X7`; `gw5 gw7`; `C9` | 2, Rollback 3 | all |
| `VS_live` | `G1 D4 d1`; `d5`; `D5 gd6` | 2, 6 | `ReadsRight`; `Termination` under `FairSpec` |
| `VS_alone` | the same | 2, 6 | `ReadsRight`; `CallsEnd` under `AloneSpec` |

The mutations and witnesses run on programs of one to three calls a thread.

## The version store: the same programs on the code

`kovan-mvcc/tests/shuttle_versions.rs` runs these programs on a `Chain` under shuttle, 20,000
random schedules and 20,000 with few changes of thread each, with and without `recycle`. A run is
right when some order of the calls that respects real time gives their answers from two sorted
maps, a read as its two questions and the data a running collection took as the model has them
(`ReadsRight`); when no walk reads a version after it was freed (`NoFreedRead`: a test build hands
every retired version to the reclamation at once, and a dropped version carries a mark); when no
version that left a list is linked in it once every call has returned, and none is alive after the
chain's drop (`NoLeak`); and when every call ends within a bound of steps (`CallsEnd`).
`VS_protocol` runs under the contract there too, and a read that finds a Put finds its value
(`DataKept`).

Each wrong rule above was put into `versions.rs`, one at a time, and the test named here failed:

| the wrong rule | test | what failed |
|---|---|---|
| `unlink_without_mark`, `insert_ignores_mark` | `unlink` | a version alive after the chain's drop |
| `unlink_not_finished` | `neighbours` | a version that left the data still linked at the end |
| `retire_before_unlink` | `a_version_is_retired_once_it_is_off_the_data`, a written schedule | a version read after it was freed |
| `release_ignores_other_list` | `one_list` | with `recycle`, a version read after it was freed; without, the allocator ends the process at the version's second free |
| `claim_without_check` | `two_records` | a walk that does not end |
| `claim_again` | `claim_again` | the claim of a version whose record link is frozen |
| `replace_in_two_steps` | `replaced` | no order gives the answers |
| `value_not_checked` | `deleted`, and `any_order` of `tests/version_store.rs` | the same; an answer two sorted maps do not give |
| `cut_past_watermark`, both lists | `cut`, `cut_data`, and `any_order` | the same |
| `cut_without_freeze` | `behind_cut` | a version alive after the chain's drop |
| `freeze_keeps_link` | `a_walk_at_a_record_a_collection_took_does_not_go_on_to_one_born_later`, a written schedule | a version read after it was freed |
| `floor_after_release`, `jump_ignores_floor` | `jump` | the same |
| `push_ignores_floor` | `push` | the same |
| `floor_kept_across_restart` | `far_put` | a put that does not end |
| `rollback_hides_one` | `rolled`, and `any_order` | no order gives the answers; an answer two sorted maps do not give |
| `rollback_passed_once` | `rollback` | no order gives the answers |
| `rollback_end_alone` | `two_walks_that_end_at_nothing_behind_two_rollback_records_are_not_alike`, a written schedule | the same |
| `rollback_jumped_over` | `a_walk_leaves_a_rollback_record_by_its_link_and_knows_it_passed_one`, a written schedule | the same |
| `frozen_waited_for` | `alone` | a walk that does not end |

The four written schedules are the ones 20,000 schedules of each kind did not reach: they hold a
thread at a step a test build names (`probe::STEP` in `versions.rs`) while the others run. Two of
the wrong rules show here in another way than in the model, which knows the instant each call takes
effect and the test does not: `claim_again` by the check that a version is claimed once, and
`rollback_jumped_over` on a program of its own, in which a collection begins after the commit it
keeps.


## Code map

### `Mvcc.tla`

| label | function | code | step |
|---|---|---|---|
| `BG0` | `begin_with_isolation`, `ActiveTxnRegistry::register` | `percolator.rs:424-425`, `:34-36` | the registry's insert under `issued` |
| `BG1` | `begin_with_isolation`, `take_timestamp`, `get_timestamp` | `percolator.rs:426`, `:12-16`, `timestamp_oracle.rs:41-44` | `start_ts`, the counter's fetch-add, `issued`'s fetch-max |
| `BG1b` | (`oracle_load_store`) | | the store of the value loaded |
| `BG2` | `ActiveTxnRegistry::register` | `percolator.rs:427`, `:34-36` | the entry's value replaced by `start_ts` |
| `OP` | `write`, `delete`, `read` | `percolator.rs:603-623`, `:514-536` | the thread's own work: the buffer, a read of a buffered key, a Repeatable Read or Serializable `read_ts` |
| `XR1`, `XR2` | `InflightWriteRegistry::register` (the embedder) | `percolator.rs:139-145` | the insert, then the epoch's fetch-add |
| `RO` | `read`, `get_timestamp` | `percolator.rs:540` | ReadCommitted's `read_ts` |
| `RL` | `read`, `get_lock`, `DefaultBackoff::backoff` | `percolator.rs:545-587`, `storage.rs:189-191`, `backoff.rs:39-53` | the lock loaded; look again, or give up: `Err(LockConflict)` |
| `RW` | `read`, `read_committed`, `latest_commit` | `percolator.rs:593-599`, `storage.rs:235-240`, `versions.rs:464-474` | the latest Put or Delete at or before `read_ts` |
| `RD` | `read_committed`, `value_of` | `storage.rs:241-246`, `versions.rs:385-388` | the value beside the record, or the data at the record's `start_ts`, or None |
| `DR1`, `DR2` | `Drop`, `rollback` | `percolator.rs:870-877`, `:848` | the in-flight registry's removal (`rollback`), then the active one's |
| `CM0` | `commit`, `commit_registered` | `percolator.rs:630-642` | `committed`, a read-only commit's return |
| `PL`, `PL2` | `prewrite` pass 1, `put_lock` | `percolator.rs:741-750`, `storage.rs:193-209` | the lock's `insert_if_absent` |
| `PF` | `prewrite` | `percolator.rs:744-746`, `:758-760`, `:765-767` | a lock taken released, in the order taken |
| `RBP` | `commit`, `rollback` | `percolator.rs:651-654`, `:848` | the in-flight registry's removal after a failed prewrite |
| `PC` | `prewrite` pass 2, `get_latest_write` | `percolator.rs:753-774`, `storage.rs:221-226` | the latest record against `start_ts` |
| `PD` | `prewrite` pass 3, `put_data` | `percolator.rs:777-781`, `storage.rs:251-254` | the data at `start_ts` |
| `SL` | `commit` | `percolator.rs:658-662` | `ssi_commit_lock` taken |
| `SV` | `commit`, `get_latest_commit` | `percolator.rs:665-681`, `storage.rs:228-233` | a read-set key's latest commit |
| `CT` | `commit`, `take_timestamp` | `percolator.rs:688` | `commit_ts`, `issued`'s fetch-max |
| `CP1` | `commit_primary`, `get_lock` | `percolator.rs:786-796` | the primary's lock, its own |
| `CP2` | `commit_primary`, `put_write` | `percolator.rs:799-809`, `storage.rs:215-219` | the primary's record: the commit |
| `CP3` | `commit_primary`, `delete_lock` | `percolator.rs:812`, `storage.rs:211-213` | the primary's lock deleted |
| `CS1`, `CS2`, `CS3` | `commit_secondaries` | `percolator.rs:817-844` | a secondary's record, its lock loaded, deleted when its own |
| `CE` | `commit` | `percolator.rs:703-707` | the removal outside external-apply mode, the guard dropped |
| `UR`, `URX` | `commit` | `percolator.rs:632-635` | the active registry's removal, once the commit or its rollback is done |
| `XA` | `mark_txn_applied` (the embedder) | `percolator.rs:327-329`, `:148-150` | the in-flight registry's removal after the apply |
| `RB0` | `commit`, `rollback` | `percolator.rs:693`, `:848` | the in-flight registry's removal |
| `RB1`-`RB4` | `rollback`, `get_lock`, `delete_lock`, `delete_data`, `put_write` | `percolator.rs:849-866`, `storage.rs:260-262` | the lock loaded; then the lock, the data, the Rollback record |
| `HZ0` | `safe_read_ts` (the embedder's `oracle_now`) | `percolator.rs:347-361` | `oracle_now` from the oracle |
| `HZ1`-`HZ3` | `min_ts` | `percolator.rs:160-172` | the epoch loaded; the walk's start and end |
| `HZ4` | `min_ts`, `safe_read_ts` | `percolator.rs:173-183`, `:361-381` | the epoch again, the merge; the answer, or a spin |
| `GC0`, `GC1` | `gc_watermark`, `min_active_ts` | `percolator.rs:393-398`, `:50-60` | `issued` loaded, the walk's start and end, the least of the two |
| `GC2`, `GC3` | `gc_writes`, `gc_data` of the storage and of the chain | `storage.rs:267-278`, `versions.rs:570-648` | one key's collection, a step each here; their own steps are `Versions.tla`'s |

### `Versions.tla`

All in `versions.rs`; the calls of `Storage` in `storage.rs` pin, look the chain up and run one of
them.

| label | function | step |
|---|---|---|
| `OP` | the call of `Storage` | the last call's guard dropped, the next one's `pin()`, a new version allocated |
| `DH` | `Chain::find`'s callers | the data list's head loaded |
| `DN` | `Chain::find` | a version's data link loaded: frozen, taken off; else the walk ends or goes on |
| `DU` | `Chain::find`, `Chain::unlink` | the compare-exchange that takes a deleted version off the list |
| `DO`, `GO`, `KO` | `release` | the state's fetch-and; the last list a version leaves retires it |
| `DI` | `Chain::put_data` | the compare-exchange that puts the version in |
| `DT` | (`replace_in_two_steps`) | |
| `DR` | `Chain::put_data` | over a version of its `start_ts`: that one's link frozen, naming the new one |
| `DX` | `Chain::delete_data` | the version's link frozen |
| `RH` | `Chain::seek` | the records list's head loaded |
| `RN` | `Chain::seek`, `Chain::latest_commit` | a record's jump taken, or its link loaded; the walk's end |
| `RF` | `Chain::seek` | the floor loaded, once in a walk |
| `RV` | `Version::live_value`, `Chain::value_of`, `Chain::data_at` | the data link beside the record: not frozen, the value is the key's |
| `WC`, `WS` | `Chain::claim` | the data list's head loaded; the version's state compare-exchanged |
| `WF` | `Chain::jump_over` | the floor loaded, before the predecessor's jump target is read |
| `WP`, `WI` | `Chain::put_write` | the compare-exchange that puts the record in, at the head or behind a newer one |
| `KL`, `KF`, `KC` | `Chain::gc_writes` | the kept record's link loaded, the floor raised, the cut |
| `KZ` | `Chain::gc_writes` | a cut record's link swapped for null, frozen |
| `GL`, `GC` | `Chain::gc_data` | the kept commit's data link loaded, the cut |
| `GF` | `Chain::gc_data` | a cut version's link swapped for null, frozen |

## TLC results

The run recorded in `tlc-run.txt` (as many workers as the machine has threads for a passing
configuration, one for a violation, at low priority on a 16-thread machine shared with other
work): 107 of 107 configurations match `EXPECTED.txt`, in 835 s of TLC time, 438 s for the 53
of `Mvcc.tla` and 397 s for the 54 of `Versions.tla`.

Of `Mvcc.tla` the largest passing ones are `MV_ext` (7,127,582 distinct states, 84 s),
`MV_ssi_rollback` (3,422,064, 26 s), `MV_ser` (2,691,886, 29 s), `MV_rw` (2,347,872, 25 s) and
`MV_gc_rollback` (1,021,644, 8 s). The longest run that breaks a property is
`MV_mut_ssi_latest_record` (3,280,327 distinct states, 98 s, on one worker): the trace of the
masked validation needs four transactions.

Of `Versions.tla` the largest passing ones are `VS_replace_cut` (5,402,078 distinct states,
50 s), `VS_jumps` (3,262,300, 39 s), `VS_data` (3,181,996, 37 s), `VS_order` (2,129,473, 34 s)
and `VS_far` (1,665,054, 18 s). The longest run that breaks a property is
`VS_mut_rollback_end_alone` (173,490 distinct states, 13 s); every other mutation and witness
of the store ends within 4 s.

The traces of the five configurations that break a liveness property (`MV_mut_read_waits`,
`MV_mut_secondary_keeps_lock`, `MV_mut_spin_unbounded`, `MV_mut_ssi_lock_kept`,
`VS_mut_frozen_waited_for`) are not the same behaviour in every run: this run's differ from
those of the run before it, and each breaks the property `EXPECTED.txt` names.
