# The multi-version concurrency control (`Mvcc.tla`, `Versions.tla`, `Locks.tla`, `Ended.tla`)

One family of [kovan's TLA+ models](../README.md), which says how to run them. Four models:
`Mvcc.tla` is the protocol, in which each call of the storage is one step, `Versions.tla`
is the storage of one key at its own atomic steps, which shows that each of its calls takes
effect in one of them (`ReadsRight`, `ListIsStore`), `Locks.tla` is the lock of one key
as the public calls take it, a second time by its holder too, and `Ended.tla` is the end of
a transaction that cannot take its entry out of the active registry. The configurations
`MV_*` run the first (`MC_Mvcc.tla`), `VS_*` the second (`MC_Versions.tla`), `LK_*` the
third, `EN_*` the fourth. The sections on the version store come after the protocol's, the
lock's after those, and the registry's last.

## The protocol: what is transcribed

`kovan-mvcc` (`kovan-mvcc/src/percolator.rs`, `percolator/registry.rs`, `percolator/commit.rs`,
`storage.rs`, `timestamp_oracle.rs`) at the grain of its atomic steps: the timestamp oracle, the three columns
of `InMemoryStorage` (each key's lock, its records by `commit_ts`, its data by `start_ts`), the
two registries, each transaction's word, and the transactions. Each process is one transaction
running a fixed program (`MC_Mvcc.tla`): its isolation level, its reads, writes and deletes in
order, and its end, a commit or a drop. Values are the writing transaction's id, and a setup
transaction 0 committed the keys a configuration seeds (start 1, commit 2).

No commit takes a lock of the database, and none waits for another. What a transaction's locks
mean to the others is in its word, which they find in `ActiveTxnRegistry` by the id in the lock:
OPEN until it commits, STAMPING from before it asks the oracle for its `commit_ts`, then that
`commit_ts`, and OPEN again when the commit is refused.

- `begin_with_isolation` puts the transaction's word in `ActiveTxnRegistry`, with the instance's
  greatest timestamp taken so far (`issued`, a bound below every later one), takes `start_ts` from
  the oracle, `counter.fetch_add(1) + 1` (recording it in `issued`), and stores it in the entry in
  place of the bound.
- `write` and `delete` only buffer; the first key written is the primary. A read of a buffered
  key answers the buffer.
- `read` takes `read_ts` (a fresh timestamp under ReadCommitted, `start_ts` otherwise) and asks
  the storage for both of its looks in one call, `Storage::read_at`: the key's lock first, and
  then the records. `InMemoryStorage` makes the two lookups under one guard, which changes no
  step: a guard holds memory, not a writer. A lock of a transaction that started at or before
  `read_ts` is handed back to the transaction (`wait_for`), with no guard held, and it looks at
  the holder's word. OPEN, or a `commit_ts` above `read_ts`, it reads on: the holder commits above
  `read_ts`, if it commits. STAMPING, it settles the word as a validation does (below) and goes by
  what the word holds then. A `commit_ts` at or below `read_ts`, or no word (the holder ended, or
  is of another database instance), it backs off and looks again, or gives up and answers
  `Err(LockConflict)` (`BackoffAction::Abort`). Then the storage loads the latest Put or Delete
  record at or before `read_ts` and the data at the `start_ts` that record names; data that is
  gone is `Err(StorageError)`. A Serializable read puts the key in its read set before the call,
  on every path. The lock is looked at before the records because a commit writes its record
  before it lets its lock go: the other order misses a commit between the two looks
  (`MV_mut_read_records_first`).
- `commit` prewrites. Pass 1 takes each key's lock in sorted order with `insert_if_absent` (another
  transaction's lock is a `LockConflict`). Pass 2 loads each key's latest record of any kind and
  refuses one at or after `start_ts`. Pass 3 writes the data at `start_ts`. A failed pass releases
  the locks it took, one `delete_lock` each.
- Then `commit_ts`. The transaction stores STAMPING in its word, asks the oracle, and puts the
  answer in the word with a compare-exchange from STAMPING. Where that fails another transaction
  settled the word first, and the `commit_ts` is the one it put there.
- A Serializable transaction validates each key it read, by its lock, then its records. A lock of
  another transaction that started before `commit_ts` leads to the holder's word: OPEN, above
  `commit_ts` or below `start_ts`, it passes over it; between the two it fails
  (`SerializationFailure`); STAMPING, it takes a timestamp from the oracle, above its own, and puts
  it in the holder's word with the same compare-exchange, then judges what the word holds. A holder
  without a word is of another database instance, or ended: the same lock still there is a
  `LockConflict`. Of the records it looks at the latest commit: between `start_ts` and `commit_ts`
  it fails; above `commit_ts` it looks once more, at the latest at or below `commit_ts`. None
  there, it asks the key's floor: 0, no collection took a record of the key, which had no commit
  there, and the key is good; under another floor it fails. No step of a validation waits.
- `commit_primary` loads the primary's lock, writes its record, deletes its lock;
  `commit_secondaries` writes each other key's record and deletes its lock if it is still the
  transaction's, in the buffer's order (any order here). Then the transaction leaves
  `ActiveTxnRegistry`.
- A refused commit takes its word back to OPEN, unregisters the writer from `InflightWriteRegistry`
  and, for each buffered key whose lock is its own, deletes the data at `start_ts`, then the lock.
  It writes no record. `Drop` of a transaction whose commit never ran removes its two registry
  entries: it holds no lock and has put no data.
- A panic that unwinds out of `commit` (`MayPanic`, `PanicSpec`: an oracle's or a storage's own
  code) can strike before any step from the first lock to the last. `Drop` runs then: with the
  primary's record there the rest of the commit is done, without it the transaction is rolled back.
- External-apply mode (`set_external_apply`): the embedder registers each writer in flight at its
  first write (`InflightWriteRegistry::register`: the insert, then the `insert_epoch` fetch-add),
  commit leaves it registered, and the embedder unregisters it with `mark_txn_applied` after its
  own apply. A process of its own calls `safe_read_ts(oracle_now)` with a fresh `oracle_now`.
  `min_ts` loads the epoch, walks the registry, loads the epoch again, and merges an unstable pass
  into the least value seen, answering that after `SCAN_RETRIES` passes. `safe_read_ts` answers
  `oracle_now` when no writer is at or below it, spins and calls `min_ts` again below the cap, and
  past it answers `min(oracle_now, m.saturating_sub(1))`.
- A transaction that asks for its horizon (`HzTxn`, in the place of that process): it begins as
  every transaction does and calls `Txn::safe_read_ts` `HzRounds` times. A call keeps what the
  transaction's word holds and stores 0 (`ASKING`) in its place, runs `min_ts`'s passes with its
  `start_ts` as `oracle_now`, and stores the least of the answer and what the word held. After a
  call the transaction reads any key at any answer it was given, any number of times
  (`Storage::read_committed`, one step), and then asks again or ends. A configuration can have
  the embedder register its writers in flight without external apply too (`InflAlways`): commit
  takes them out at its end.
- Garbage collection: the crate never calls `gc_writes` or `gc_data` itself. A process of its own
  runs them as an embedder would, for each key or passing one over, with the watermark from
  `KovanMVCC::gc_watermark` (`Watermark = "registry"`: `issued` loaded as a bound, then the walk
  of `ActiveTxnRegistry`, the least of the two; then `insert_epoch` loaded, and where it is above
  0 a walk of the writers in flight and a second walk of the active registry, the least of the
  three answers. A walk of the active registry reads, of the word of the transaction that asks,
  one of the values the word held during the walk) or with any watermark at or below every timestamp
  a live transaction reads at (`"sound"`, an embedder that computes it right), or with any
  watermark at all (`"any"`: `min_active_ts_bounded`, which leaves old transactions out on
  purpose, or a watermark of the embedder's own). `gc_writes` keeps the latest Put or Delete at
  or below the watermark and every record above it; `gc_data` keeps the data that commit names
  and every version above it.
- The floor of a key: the greatest `commit_ts` a collection kept with records under it, raised
  in the step that takes them. A read that finds no commit at or below its timestamp looks at
  it: above 0, the read answers `Err(StorageError)`, records of the key were collected and its
  version may be among them; else None. Under `"registry"` and `"sound"` no read that finds no
  commit meets a floor above 0 (`SoundReadsAnswered`). Under `"any"` the read below a watermark is told so, and what it
  does answer is still its snapshot (`SnapshotRead`). There a read can also find its record
  and not its data: `gc_data` keeps the data of the commit it finds, which can be a newer one
  than `gc_writes` kept, put between the two; that read answers `Err(StorageError)` too.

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
  atomics are the oracle's and `issued`'s `SeqCst` ones, the epoch's `Release` fetch-add and
  `Acquire` loads, each transaction's word (`percolator/registry.rs`, `percolator/commit.rs`) and those of
  the version chain (`versions.rs`), these two with a reason beside each; everything else goes
  through `kovan_map`, whose families and tests cover its orderings. The word's rest on those
  reasons. The chain's are run, not proved: CI's Miri run (`.github/workflows/miri.sh`) runs the
  chain's unit tests and `tests/version_store.rs`, whose threaded tests go under its weak-memory
  emulation, and `tests/shuttle_versions.rs` runs the store's programs under shuttle, which
  schedules at every atomic operation and is sequentially consistent. `tests/shuttle_commit.rs`
  runs whole commits the same way, the word and the registries with them.
  `tests/shuttle_lock_table.rs` races `LockTable::try_lock`, whose `insert_if_absent` logic
  `put_lock` copies. The native tests (`tests/concurrent_stress.rs`, `tests/stress_bank.rs`,
  `tests/minimal_bank.rs` and the others) run the protocol on threads.
- Rollback records. No commit writes one, so the model has none, and `get_latest_write` and
  `get_latest_commit` answer alike in it. A storage can hold some all the same: 0.2.6 and before
  wrote one at each key of a commit that its validation refused, and `Storage::put_write` takes one
  from any caller. What the crate does at one is checked elsewhere:
  - a read that asks for a commit passes over it: `Versions.tla`, `ReadsRight` in `VS_rollback`,
    `VS_twice` and `VS_equal`, with four wrong ways to do it as mutations (`VS_mut_rollback_*`);
  - a collection keeps the commit under it: the same configurations, `CutAtCommit`; the Lean
    proof's `gcWrites_keeps_reads`; and `gc_writes_keeps_the_commit_under_a_rollback_record` of
    `kovan-mvcc/tests/model_findings.rs`, which puts the record by hand;
  - a validation asks for the latest commit and not for the latest record:
    `a_rollback_record_does_not_hide_a_commit_from_ssi` there, by hand too;
  - pass 2 refuses a record at or after `start_ts` whatever its kind: `PC` is that one comparison.
- The backoff's count is folded: a read that meets a lock may look again or give up at any look.
  The code gives up at its ninth look (`DefaultBackoff`; the Lean proof checks the schedule), and
  every behaviour of the code is one of the model's: a give-up at an earlier look is the code's
  ninth look with the looks between, steps of the reader alone that change nothing, taken in a
  row. The model has more behaviours (a read that waits longer), so a passing check covers the
  code, and every `BackoffStrategy` an embedder installs with `set_backoff`. That the strategy gives
  up at last is what `ReadersSpec` assumes of it (`GivesUp`): a read looks at the lock and at the
  word again and again, two steps, which weak fairness alone would let go on for good.
- `SPIN_CAP` (40) and `SCAN_RETRIES` (64) are 1 and 2 here. A spin and an unstable pass only read
  shared state, so the code's further spins and passes, taken in a row with nothing else moving,
  end as the model's last one does; a cap the model reaches sooner than the code only adds
  behaviours. `safe_read_ts`'s PAUSE loop is its own thread's work.
- Timestamps are counted without wrapping. The Lean proof (`proofs/lean/Kovan/Mvcc.lean`) shows
  the oracle answers `c + k + 1`, increasing, until the counter reaches `u64::MAX`, and what comes
  after.
- Transaction ids are the process ids: distinct, which is all the protocol asks of them (random
  122-bit ids are distinct but for a chance the model does not take; those of a build without
  `std`, a timestamp of the oracle and a count, are distinct while the oracle's timestamps are:
  `txnId_inj` of `proofs/lean/Kovan/Mvcc.lean`). `short_value` is always `None`
  in the code. `LockInfo::primary_key` is never read by anything in the crate (no transaction
  resolves another's lock), so the model leaves it out.
- Taken together: `begin`'s load of `issued` and the registry's insert (a bound loaded earlier is
  lower, and so is a watermark that reads it); the GC's walk and the timestamps in the words it
  yields, read at its end (they only rise, so the code's walk reads none higher); the look for a
  key's record and its write in what a panic left (`FW2`: the key's lock is held, and only its
  holder writes there, `HolderWrites`).
- After its compare-exchange on another's word (`GW`) the model looks at the word in a step of its
  own, and the code goes by what the exchange answered, which is that look made at once.
- A validation that comes to a key its transaction wrote too finds its own lock and passes on; the
  model leaves such a key out (`LookAt`; the mutation `own_lock_refused` does not).
- `put_lock` finding the transaction's own lock is unreachable: pass 1 locks each key once. It is
  transcribed and never taken. `commit_primary`'s `PrimaryLockMissing` and `PrimaryLockMismatch`
  are unreachable too, since no thread deletes a lock that is not its own (`PrimaryHeld` checks it).
- A registry's `register` and `unregister` steps are left out where no thread reads that registry
  (no GC, no `safe_read_ts` caller), and outside external-apply mode `inflight_writes.unregister`
  removes an entry no one made.
- Not modelled: `min_active_ts_bounded`, which leaves transactions older than `max_age` out of the
  watermark on purpose (their reads are not protected); `len` and `is_empty`; an entry a caller
  registers in `ActiveTxnRegistry` by hand, which has no word; the walk of `scan_write_keys` (the GC
  takes each key or passes it over, which covers any subset a walk yields);
  `MockTimestampOracle::set`, a test hook that can move the counter back; `Storage` implementations
  other than `InMemoryStorage`; an embedder that registers writers outside external-apply mode; a
  panic inside a commit in external-apply mode (what `Drop` rolls forward stays registered until
  `mark_txn_applied`, as what a commit that returned leaves does); a second panic inside the `Drop`
  a first one runs. Each transaction's operations run in program order on one thread.

## The protocol: properties

Every check made at the step it is about is recorded in `errs`; each of these invariants says one
kind of check never failed.

- `TsIncreasing`: every timestamp the oracle hands out is greater than every one it handed out
  before, so no two are equal.
- `SnapshotRead`: a read that answers from the version chain answers the value of the latest
  version committed at or before its read timestamp (`start_ts`, or ReadCommitted's fresh one),
  None for a Delete or no version. The latest version is that of the transaction with the
  greatest `commit_ts` at or below the read timestamp among those that wrote the key. A transaction
  counts from the moment it takes its `commit_ts`, unless its validation refuses it afterwards.
- `NoDirtyRead`: no read answers a value whose transaction had not taken a `commit_ts` at or before
  the read's timestamp, or was refused after it.
- `VersionData`: the version a read finds still has its data (not under `"any"`, where a
  collection may take the data of a read it does not wait for).
- `SoundReadsAnswered`: under a watermark that waits for it, no read is answered that its
  versions were collected.
- `GiveUpSound`: a read that gives up answers no value: `Err(LockConflict)`, never a None the
  snapshot may contradict.
- `SerialReads`: a Serializable transaction that commits read no key that another transaction, of
  any level, committed between its `start_ts` and its `commit_ts`. With the snapshot reads of the
  read-only Serializable transactions (which validate nothing: `commit` returns before the
  validation when nothing was written), this makes the Serializable transactions serializable in
  timestamp order, beside writers of the weaker levels.
- `RefusedForCause`: a `SerializationFailure` is answered only when another transaction has a
  `commit_ts` after the reader's `start_ts`, was not refused before, and wrote a key it read.
  That is weaker than "only for a commit between its two timestamps", and the code is: a
  validation refuses for a holder with a smaller `commit_ts` that is refused in its turn
  (`MV_wit_vain_fail`), and for a key whose every commit is above its `commit_ts` at the second
  look, under a floor: a collection above `commit_ts` took records of it
  (`MV_wit_floor_refusal`). The Lean proof states which keys are refused (`ssiFails_iff`,
  `ssiConflictFloor_exact`, `ssi_floor_sound` in `proofs/lean/Kovan/Mvcc.lean`).
- `RefusedExactly`: where no collection passes a transaction that validates (no collector, or
  the watermark of `gc_watermark`), a refusal by a key's records is of a key that another
  transaction committed after the `start_ts` and at or below the `commit_ts`. A key committed
  for the first time above the `commit_ts` is no such key, and the validation passes it
  (`MV_wit_first_commit`).
- `OneCommits`: when every transaction that tries to commit something is done, one of them
  committed: no set of transactions fails for one another's sake.
- `WatermarkSound`: a GC watermark from `gc_watermark` is at or below every timestamp a live
  transaction (begun, not yet committing or dropped) reads at.
- `SafeReadTs`: `safe_read_ts` never answers a horizon at or above the `commit_ts` of a writer
  whose external apply has not finished (`mark_txn_applied` has not returned).
- `PinnedRead`: a read of a key at an answer of `Txn::safe_read_ts`, by the transaction that
  asked and at any time before it ends, answers the value the key has in the snapshot at that
  answer, whatever was committed, applied and collected at `gc_watermark` since: no error that
  the key's versions were collected, and no record without its data. The transaction's word and
  the three walks of `gc_watermark` hold it: no two of the walks do (`MV_mut_gc_first_walk_only`,
  `MV_mut_gc_no_inflight_walk`, `MV_mut_gc_no_second_walk`, `MV_mut_gc_inflight_first`), with
  external apply or without it (`MV_mut_gc_first_walk_only_native`), and the registry of writers
  is asked whether it was ever used after the first walk, not before (`MV_mut_gc_epoch_first`).
- `FirstCommitterWins`: two transactions that overlap in time (each `start_ts` below the other's
  `commit_ts`) and write a common key do not both commit (write their primary's record).
- `PrimaryDecides`: a secondary's commit record exists only once its primary's does.
- `AllOrNothing`: a finished transaction committed every key it wrote, or none, and it committed
  exactly when it has a `commit_ts` and was not refused after it.
- `PrimaryHeld`: `commit_primary` always finds the primary's lock its own.
- `HolderWrites`: every record and every data version is put or deleted by the transaction that
  holds the key's lock.
- `AddsNewest`: a record or a data version that is put is newer than every one its key has, and a
  data version that is deleted is the newest. With `HolderWrites` this is the contract
  `VS_protocol` runs the version store under.
- `NoLeak`: when every thread is done, no lock is left, no data of a transaction that did not
  commit, and both registries are empty. Records stay: the crate never collects them itself.
- `Termination` (under `FairSpec`, every thread's steps taken fairly): every transaction, GC pass
  and `safe_read_ts` call ends. `LocksReleased` (the same): every lock is released.
- `ReadersEnd` (under `ReadersSpec`: only the read-only transactions and the `safe_read_ts`
  caller are scheduled fairly, and a writer may stop anywhere, holding its locks or its
  registration): every reader and every `safe_read_ts` call ends, as the code documents. A read
  backs off and gives up; `safe_read_ts` pins below a writer past its cap.
- `CommitEnds` (under `CommitSpec`: only the first transaction is scheduled fairly, every other one
  may stop anywhere, in the middle of taking its `commit_ts` too): its commit ends. No commit waits
  for another transaction.

## What TLC found

### In the code of 0.1.22

TLC broke six properties on that code (`kovan-mvcc/tests/model_findings.rs` has a test for each
that fails on the old rule). Four of the six rules have a passing configuration here, and the old
rule is kept as a mutation:

- The give-up (`MV_give_up`; `giveup_answers_none`, `GiveUpSound`): a read that kept meeting a
  lock gave up and answered None, the answer for a key that holds no value, though the lock's
  holder could commit into the read's snapshot. `read` now returns
  `Result<Option<Vec<u8>>, MvccError>` and answers `Err(LockConflict)`; the backoff strategy the
  caller sets decides how long it waits.
- `gc_data` (`MV_gc_data`; `gc_keeps_latest_data`, `VersionData`): it kept the latest data at or
  below the watermark, so a prewrite not yet committed took the committed version's data under it.
  It keeps the data the latest commit names now (Lean: `gcData_keeps_reads`).
- The watermark (`MV_watermark`, `MV_watermark_read`; `register_after_ts` and `walk_only`,
  `WatermarkSound`): `begin` took `start_ts` and only then registered, and `min_active_ts`'s walk
  may miss an entry inserted during it, so a GC could take a later transaction's `start_ts` as the
  watermark and collect versions an earlier one reads. Now `begin` registers first, under a bound
  at most its `start_ts`, and `gc_watermark` bounds the walk by `issued` loaded before it: a
  transaction the walk misses registered after it began, and its `start_ts` is above the bound.
- The unregister order (`MV_inert_unregister_first`): `commit` unregistered at its start and `Drop`
  before its rollback, so a watermark could pass a prewrite. With the GC passes fixed no property of
  the collection tells the two orders apart. The commit needs the order: a validation that finds a
  lock and no word takes the holder for one of another database (`MV_mut_unregister_first`,
  `OneCommits`).

The other two were rules about the Rollback record a refused commit left, and since no commit
leaves one their configurations are gone from this model:

- The SSI validation read each key's latest record, and a Rollback record above a commit hid the
  commit, letting two Serializable transactions that each read what the other wrote both commit. It
  asks for the latest commit now (`get_latest_commit`).
- `gc_writes` kept the latest record at or below the watermark, of any kind, so a kept Rollback
  record took the commit under it. It keeps the latest commit now.

Both rules still matter for a storage that holds such a record; the list of what is left out, above,
says where each is checked.

### In the code with a mutex around the Serializable commit

Before 0.2.7 a Serializable commit held one mutex of the database, `ssi_commit_lock`, from before
its validation to its end, and `SerialReads` counted only the writers that are Serializable
themselves. Stated for writers of every level, as it is now, the model of that code broke it
(`MV_mixed`'s program): a ReadCommitted or Repeatable Read writer does not take the mutex, so it
can hold a `commit_ts` below the validating transaction's with its record not written yet, and the
validation looked at records only. The look at the lock closes that.

### In rules that looked right

The commit without a mutex and the version store were first written in ways that TLC broke. Each is
kept as a mutation:

- Waiting for a younger transaction's lock and failing on an older one's (`age_rule`,
  `OneCommits`): two transactions that both write one key and conflict on another both fail, one in
  its prewrite and one in its validation. Failing on every lock (`refuse_any_lock`) fails both of a
  plain write skew, and waiting for every lock (`wait_any_lock`, `Termination`) hangs both.
- A word that goes from OPEN to its `commit_ts` with nothing before the oracle is asked
  (`stamp_after_ts`), or a STAMPING holder that is passed over (`stamping_passed_over`): the holder
  may have been answered a smaller timestamp already (`SerialReads`). A read goes by the same word,
  so the first breaks `SnapshotRead` too, and so does a read that passes over a STAMPING holder
  (`read_passes_stamping`).
- One look at the records at or below `commit_ts` (`one_look_at_records`, `SerialReads`): a
  collection past that timestamp took the commit it would have found. The same with two looks
  and the floor not asked (`floor_ignored`), or asked before the second look
  (`floor_before_look`): the collection came between. Refusing whenever the second look finds
  none (`none_refused`, `RefusedExactly`) is what 0.2.7 did first: it refuses a key committed
  for the first time above `commit_ts`, which is no conflict.
- In the store, a Rollback record that is passed over by its jump (`rollback_jumped_over`), a read
  that passes over one and answers after one walk (`rollback_passed_once`), or that compares only
  where two walks ended (`rollback_end_alone`): each answers a commit that was the latest at no
  moment of the call (`ReadsRight`). A walk that passed over a Rollback record is made again until
  two in a row pass over the same one last and end at the same version.

Where the code and its docs disagreed, now fixed: `lib.rs` says which isolation level gives
snapshot isolation (`begin()` gives ReadCommitted); `InflightWriteRegistry::register` keeps the
first `start_ts`, as its doc says (`insert_if_absent`); `set_external_apply`'s doc names
`mark_txn_applied`, and the `inflight_writes` field's says the embedder registers. Left as they are:
the epoch validation of `min_ts`, whose comment gives a relocation as its reason where
`HopscotchMap::iter`'s contract (which the hopscotch family checks) already yields an entry present
for the whole walk (`MV_inert_epoch_ignored` passes: it is harmless); `LockTable`, exported as the
lock manager but unused by the protocol, which takes its locks with `InMemoryStorage::put_lock`;
and `LockInfo::primary_key`, which nothing reads.

## The protocol: mutations and witnesses

Each mutation puts back one wrong rule and lists its property first, the others after it, so that
TLC, which stops at the first state that breaks any of them, names the one the mutation is for.
Where a second property names the same fault it is left out of the list. `lock_get_then_insert`,
`rollback_unlocks_first`, `stamp_after_ts` and `given_ts_ignored` have two configurations each, one
for each of the two properties they break. The liveness mutations check their temporal property
alone.

| configuration | the wrong rule | expected |
|---|---|---|
| `MV_mut_oracle_load_store` | `get_timestamp` as a load and a store of the counter, at begin | `TsIncreasing` broken |
| `MV_mut_read_ignores_lock` | a read goes to the write column without loading the key's lock | `SnapshotRead` broken |
| `MV_mut_read_records_first` | `read_at` loads the write column and only then the key's lock | `SnapshotRead` broken |
| `MV_mut_read_data_column` | a read answers the latest data at or below its timestamp, without the write column | `NoDirtyRead` broken |
| `MV_mut_rollback_deletes_range` | rollback's `delete_data` drops every version at or below its `start_ts` | `VersionData` broken |
| `MV_mut_skip_newer_commit` | pass 2 lets a commit at or after `start_ts` pass | `FirstCommitterWins` broken |
| `MV_mut_check_before_lock` | pass 2 runs before pass 1 | `FirstCommitterWins` broken |
| `MV_mut_lock_get_then_insert` | `put_lock` as a get, then an insert | `FirstCommitterWins` broken |
| `MV_mut_lock_get_then_insert_primary` | the same | `PrimaryHeld` broken |
| `MV_mut_secondaries_first` | commit writes the secondaries' records before the primary's | `PrimaryDecides` broken |
| `MV_mut_validate_after_primary` | the validation runs after the primary committed | `AllOrNothing` broken |
| `MV_mut_rollback_keeps_data` | rollback leaves the data at `start_ts` | `NoLeak` broken |
| `MV_mut_ext_commit_unregisters` | commit unregisters the writer in external-apply mode too | `SafeReadTs` broken |
| `MV_mut_cap_returns_now` | past the spin cap `safe_read_ts` answers `oracle_now` | `SafeReadTs` broken |
| `MV_mut_secondary_keeps_lock` | `commit_secondaries` writes the record and leaves the lock | `LocksReleased` broken |
| `MV_mut_read_waits` | a read that meets a lock looks again until it is gone, never giving up | `ReadersEnd` broken |
| `MV_mut_spin_unbounded` | `safe_read_ts` spins with no cap while a writer is at or below `oracle_now` | `ReadersEnd` broken |
| `MV_mut_giveup_answers_none` | a read whose backoff gives up answers None | `GiveUpSound` broken |
| `MV_mut_gc_keeps_latest_data` | `gc_data` keeps the latest data of any kind | `VersionData` broken |
| `MV_mut_read_ignores_floor` | a read that finds no commit answers None, whatever a collection took, as in 0.2.6 | `SnapshotRead` broken |
| `MV_mut_register_after_ts` | `begin` takes `start_ts`, then registers it | `WatermarkSound` broken |
| `MV_mut_walk_only` | the watermark is `min_active_ts`'s walk alone, with no bound | `WatermarkSound` broken |
| `MV_mut_lock_not_looked_at` | the validation looks at each key's records and not at its lock | `SerialReads` broken |
| `MV_mut_records_before_lock` | it looks at the records, then at the lock | `SerialReads` broken |
| `MV_mut_looks_before_ts` | it runs before `commit_ts` is taken | `SerialReads` broken |
| `MV_mut_stamp_after_ts` | the word goes from OPEN to `commit_ts`, no STAMPING before the oracle is asked | `SerialReads` broken |
| `MV_mut_stamp_after_ts_read` | the same | `SnapshotRead` broken |
| `MV_mut_stamping_passed_over` | the validation passes over a STAMPING holder and leaves its word | `SerialReads` broken |
| `MV_mut_given_ts_ignored` | a transaction that was given a `commit_ts` uses the one it took itself | `SerialReads` broken |
| `MV_mut_given_ts_ignored_read` | the same | `SnapshotRead` broken |
| `MV_mut_lost_race_passed_over` | a validation that loses the compare-exchange on the holder's word passes over it | `SerialReads` broken |
| `MV_mut_undecided_passed_over` | it passes over a holder with a smaller `commit_ts` and no record yet | `SerialReads` broken |
| `MV_mut_foreign_passed_over` | it passes over a lock whose holder has no word | `SerialReads` broken |
| `MV_mut_one_look_at_records` | it looks only at the latest commit at or below its `commit_ts` | `SerialReads` broken |
| `MV_mut_floor_ignored` | its second look finds no commit and it passes the key, whatever the key's floor | `SerialReads` broken |
| `MV_mut_floor_before_look` | it reads the key's floor at its first look | `SerialReads` broken |
| `MV_mut_none_refused` | it refuses a key whose second look finds no commit, whatever the key's floor | `RefusedExactly` broken |
| `MV_mut_pin_without_word` | `Txn::safe_read_ts` stores nothing in the transaction's word: the answer of `KovanMVCC::safe_read_ts`, which nothing holds | `PinnedRead` broken |
| `MV_mut_pin_without_zero` | it stores its answer, and no 0 before it asks | `PinnedRead` broken |
| `MV_mut_pin_stores_answer` | it stores its answer, not the least of the answer and what the word held | `PinnedRead` broken |
| `MV_mut_gc_first_walk_only` | 0.2.6's `gc_watermark`: the bound and one walk of the active registry, whatever was registered in flight | `PinnedRead` broken |
| `MV_mut_gc_first_walk_only_native` | the same without external apply, the writers registered in flight | `PinnedRead` broken |
| `MV_mut_gc_no_inflight_walk` | `gc_watermark` leaves out the walk of the writers in flight | `PinnedRead` broken |
| `MV_mut_gc_no_second_walk` | it leaves out the second walk of the active registry | `PinnedRead` broken |
| `MV_mut_gc_inflight_first` | it walks the writers in flight first and the active registry once | `PinnedRead` broken |
| `MV_mut_gc_epoch_first` | it loads `insert_epoch` before the bound and the first walk | `PinnedRead` broken |
| `MV_mut_failed_word_kept` | a refused transaction leaves its `commit_ts` in its word until its locks are gone | `RefusedForCause` broken |
| `MV_mut_undecided_waited_for` | the validation waits for a holder with a smaller `commit_ts` to be decided | `CommitEnds` broken |
| `MV_mut_wait_any_lock` | it waits for the lock of any transaction that started before its `commit_ts` | `Termination` broken |
| `MV_mut_age_rule` | it waits for a younger transaction's lock and fails on an older one's | `OneCommits` broken |
| `MV_mut_refuse_any_lock` | it fails on the lock of any transaction that started before its `commit_ts` | `OneCommits` broken |
| `MV_mut_stamping_refused` | it fails on a STAMPING holder | `OneCommits` broken |
| `MV_mut_own_lock_refused` | it takes its own lock, on a key it read and wrote, for another's | `OneCommits` broken |
| `MV_mut_unregister_first` | commit unregisters at its start | `OneCommits` broken |
| `MV_mut_rollback_unlocks_first` | rollback deletes the lock, then the data | `HolderWrites` broken |
| `MV_mut_rollback_unlocks_first_newest` | the same | `AddsNewest` broken |
| `MV_mut_panic_leaves_locks` | a panic inside commit leaves the transaction as it is | `NoLeak` broken |
| `MV_mut_panic_rolls_back` | `Drop` rolls back a transaction whose primary's record is there | `AllOrNothing` broken |
| `MV_mut_read_passes_stamping` | a read passes over a STAMPING holder and leaves its word | `SnapshotRead` broken |

Not every plausible wrong rule has an effect any thread can see, and four have configurations of
their own, expected to pass (`MV_inert_*`, not the code). Writing the secondaries' records first
breaks only `PrimaryDecides`: a reader goes by each key's own lock and its holder's word, and
nothing in the crate reads a primary to decide a secondary, so no read tells the two orders apart
(`MV_inert_secondaries_first`, every other safety property at `MV_si`'s size). The epoch of
`min_ts` bumped before the insert, with every pass trusted without its second load, breaks nothing
either (`MV_inert_epoch_ignored`), for the reason above; nor, for the collection alone, does
unregistering at the start of `commit` (`MV_inert_unregister_first`), now that both GC passes keep
what a read needs. A validation that waits for a holder with a smaller `commit_ts`, in place of
failing at once, is safe and ends when every thread runs (`MV_inert_undecided_waited_for`); it does
not when one stops (`MV_mut_undecided_waited_for`).

The witnesses each claim a case never happens, so their counterexamples show the passing
configurations reach it: a read finds a lock of a transaction that started before it
(`MV_wit_sight`, `NoSightW`) and one whose primary already committed (`MV_wit_half_read`,
`NoHalfReadW`), and answers from under the lock of one that has not asked for its `commit_ts`
(`MV_wit_read_pass`, `NoReadPassW`) and of one whose `commit_ts` is above its timestamp
(`MV_wit_read_above`, `NoReadAboveW`), and finds no commit under a floor above 0
(`MV_wit_told`, `NoToldW`); a read meets a version older than the key's latest commit
(`MV_wit_old_version`, `NoOldVersionW`), and a ReadCommitted read one committed after its
transaction began (`MV_wit_fresh_rc`, `NoFreshRcW`); a prewrite finds another lock
(`MV_wit_lock_conflict`, `NoLockConflictW`) and a commit at or after its start
(`MV_wit_write_conflict`, `NoWriteConflictW`); a validation fails on a record
(`MV_wit_ssi_fail`, `NoSsiFailW`) and on a lock whose holder has no record yet
(`MV_wit_lock_fail`, `NoLockFailW`), passes over a holder that has not asked for its `commit_ts`
(`MV_wit_pass`, `NoPassW`) and one that was refused (`MV_wit_failed_holder`, `NoFailedHolderW`),
fails for a holder that fails after it (`MV_wit_vain_fail`, `NoVainFailW`), gives a holder its
`commit_ts` (`MV_wit_give`, `NoGiveW`), comes too late with one (`MV_wit_late_give`,
`NoLateGiveW`), finds a holder that ended (`MV_wit_gone`, `NoGoneW`) and looks at the records a
second time (`MV_wit_second_look`, `NoSecondLookW`), finds none there and a floor of 0
(`MV_wit_first_commit`, `NoFirstCommitW`) and none under a floor (`MV_wit_floor_refusal`,
`NoFloorRefusalW`); a primary commits while a secondary is still
locked (`MV_wit_half_commit`, `NoHalfCommitW`); two transactions of two database instances over
one storage refuse each other's lock, so neither commits (`MV_wit_two_dbs`, `OneCommits`);
`safe_read_ts` pins below `oracle_now` (`MV_wit_pin`, `NoPinW`), answers `oracle_now` after
spinning (`MV_wit_drain`, `NoDrainW`), and a `min_ts` pass sees the epoch move (`MV_wit_unstable`,
`NoUnstableW`). A collection runs at the answer a transaction holds below its `start_ts`
(`MV_wit_held`, `NoHeldW`); a walk reads the 0 of a transaction that asks, and the watermark is
0 (`MV_wit_zero_seen`, `NoZeroSeenW`); `gc_watermark` finds `insert_epoch` at 0 and answers its
first walk (`MV_wit_epoch_zero`, `NoEpochZeroW`); and a transaction reads below its `start_ts`
at an answer, after a collection (`MV_wit_pinned_read`, `NoPinnedReadW`).

## The protocol: configurations

Each transaction's program is its isolation level (RR Repeatable Read, RC ReadCommitted, SER
Serializable), its operations (`r1` reads key 1, `w1` writes it, `d1` deletes it) and its end, a
commit unless marked drop. The configurations with a `safe_read_ts` caller run in external-apply
mode with `SPIN_CAP` 1 and `SCAN_RETRIES` 2; those with a transaction that asks
(`Txn::safe_read_ts`) with `SPIN_CAP` 0 and `SCAN_RETRIES` 1, and in external-apply mode but
`MV_pin_native`.

"All" is every safety property but `GiveUpSound`, `WatermarkSound`, `SafeReadTs` and `PinnedRead`
(`RefusedExactly` among them where there is no collector); "the read
properties" are `SnapshotRead`, `NoDirtyRead`, `VersionData`, `GiveUpSound`, `SerialReads` and
`WatermarkSound`.

| configuration | transactions | what else | seeded | checks |
|---|---|---|---|---|
| `MV_si` | RR `w1 w2`; RR `w2 w1`; RR `r1 r2`; RR `r2 r1` | | 1 | all |
| `MV_rc` | RR `w1 w2`; RC `r1 r2 r1`; RR `d1 w2 d2` | | 1, 2 | all |
| `MV_rw` | RR `r1 w1 r1`; RR `r1 w1`; RR `w2 w1`, drop; RC `r1 r2 w2` | | 1 | all |
| `MV_ser` | SER `r1 w2`; SER `r2 w1`; RR `r1 r2 w1` | | 1, 2 | all |
| `MV_mixed` | SER `r1 w2`; RC `w1`; SER `r1 r2` | | 1, 2 | all |
| `MV_ring` | SER `r1 w2`; SER `r2 w3`; SER `r3 w1` | | none | all |
| `MV_tangled` | RR `w1 w2`; SER `r1 w2` | | 1 | all |
| `MV_tangled3` | SER `r3 w1 w2`; SER `r1 r3 w2`; RC `w3` | | 3 | all |
| `MV_own` | SER `r1 w1`; SER `r1 w1 w2`; SER `w2 w1` | | 1 | all |
| `MV_chain` | SER `r1 w3`; SER `r2 w1`; RR `w2` | | none | all |
| `MV_foreign` | SER `r1 w2`; SER `r2 w1` | the second in another database instance | 1, 2 | all but `OneCommits` |
| `MV_two_dbs` | the same | each in a database instance of its own | 1, 2 | the same |
| `MV_panic` | SER `r1 w2 w3`; RR `w1` | a panic in either commit | 1 | all but `OneCommits` |
| `MV_panic_skew` | SER `r1 w2`; SER `r2 w1` | the same | 1, 2 | the same |
| `MV_gc_validation` | SER `r1 w2`; RR `w1`; RR `w1` | GC, a sound watermark, one pass | 1 | all but `PrimaryDecides`, `AllOrNothing` (the collection takes records they look for) |
| `MV_gc_any` | RR `w1`; RR `r1` | GC, any watermark, two passes | 1 | the read properties but `WatermarkSound` |
| `MV_gc_any_validation` | SER `r1 w2`; RR `w1`; RR `w1` | GC, any watermark, one pass | 1 | as `MV_gc_validation` |
| `MV_first_commit` | SER `r1 w2`; RR `w1` | | 2 | all |
| `MV_ext` | RR `w1`; RR `w2 w1`; RR `w2`, drop | `safe_read_ts`, one call | 1 | all, `SafeReadTs` |
| `MV_ext_ser` | SER `r1 w2`; SER `r2 w1` | `safe_read_ts`, one call | 1, 2 | the same |
| `MV_live` | RR `w1 w2`; SER `r1 w2`; RC `r2` | | 1, 2 | all; `Termination`, `LocksReleased` under `FairSpec` |
| `MV_live_skew` | SER `r1 w2`; SER `r2 w1` | | 1, 2 | `OneCommits`, `SerialReads`; the same |
| `MV_live_ext` | RR `w1`; RR `w2 w1` | `safe_read_ts`, one call | 1 | `MV_ext`'s; the same |
| `MV_live_readers` | RR `w2 w1`; RR `r1 r2` | `safe_read_ts`, one call | 1 | `MV_ext`'s; `ReadersEnd` under `ReadersSpec` |
| `MV_commit_ends` | SER `r1 w2`; SER `r2 w1` | | 1, 2 | `SerialReads`; `CommitEnds` under `CommitSpec` |
| `MV_commit_ends_foreign` | the same | the second in another database instance | 1, 2 | the same |
| `MV_inert_secondaries_first` | `MV_si`'s, with `secondaries_first` | | 1 | all but `PrimaryDecides` |
| `MV_inert_epoch_ignored` | RR `w1`; RR `w2 w1`, with `epoch_ignored` | `safe_read_ts`, two calls | 1 | `MV_ext`'s |
| `MV_inert_undecided_waited_for` | `MV_live_skew`'s, with `undecided_waited_for` | | 1, 2 | all; `Termination`, `LocksReleased` under `FairSpec` |
| `MV_give_up` | RR `w1`; RR `r1` | | 1 | the read properties |
| `MV_gc_rollback` | SER `r2 w1`; RR `w2`; RR `r1` | GC, a sound watermark, one pass | 1 | the same |
| `MV_gc_data` | RR `w1`; RR `r1` | GC, a sound watermark, one pass | 1 | the same |
| `MV_watermark` | RR `r1`; RR `r1` | GC, `gc_watermark`, one pass | 1 | the same |
| `MV_watermark_read` | RR `r1`; RR `r1`; RR `w1` | GC, `gc_watermark`, one pass | 1 | the same |
| `MV_inert_unregister_first` | `MV_gc_data`'s, with `unregister_first` | GC, a sound watermark, one pass | 1 | the same |
| `MV_pin` | RR `w1` | a transaction that asks once; GC, `gc_watermark`, one pass | 1 | all, `WatermarkSound`, `SafeReadTs`, `PinnedRead` |
| `MV_pin_native` | the same | the same, without external apply, the writer registered in flight | 1 | the same |
| `MV_pin_again` | the same | a transaction that asks twice; GC, `gc_watermark`, one pass | 1 | the same |
| `MV_pin_passes` | the same | a transaction that asks once; GC, `gc_watermark`, two passes | 1 | the same |
| `MV_pin_two` | RR `w1`, drop; RR `w1` | a transaction that asks once; GC, `gc_watermark`, one pass | 1 | the same |
| `MV_live_pin` | RR `w1` | `MV_pin`'s | 1 | `ReadersEnd` under `ReadersSpec` |

The mutations and witnesses run on smaller programs, so their traces stay short: the two
transactions of `MV_live_skew` for most of the validation's and for `panic_leaves_locks`; RR
`w1 w2`, RR `w2 w1` and RR `r1 r2` (key 1 seeded) for the oracle's, the prewrite's, the commit's and
the read's, the two `_read` ones among them; `MV_ser`'s for the rollback's and `MV_wit_ssi_fail`;
`MV_tangled`'s for `age_rule`; `MV_chain`'s for `failed_word_kept`, `MV_wit_failed_holder` and
`MV_wit_vain_fail`; one SER `r1 w1` for `own_lock_refused`; `MV_foreign`'s and `MV_two_dbs`' for
`foreign_passed_over` and `MV_wit_two_dbs`; `MV_rc`'s for `MV_wit_fresh_rc` and `MV_rw`'s for
`MV_wit_write_conflict`; `MV_live_ext`'s for `ext_commit_unregisters`, `cap_returns_now` and the
external witnesses; `MV_live_readers`' for `read_waits` and `spin_unbounded`; `MV_panic`'s for
`validate_after_primary` and `panic_rolls_back`; RR `w1 w2` and RR `r2` for `secondary_keeps_lock`;
`MV_gc_validation`'s for `one_look_at_records`, `floor_ignored`, `floor_before_look` and
`MV_wit_floor_refusal`; `MV_first_commit`'s for `none_refused` and `MV_wit_first_commit`;
`MV_pin`'s for the mutations and witnesses of the held horizon, but `gc_inflight_first`, whose
trace needs the two writers of `MV_pin_two`. The
mutations of the fixes run the programs of the
configurations they guard. `MV_inert_secondaries_first` reaches exactly as many states as `MV_si`;
the same rule breaks `PrimaryDecides` in `MV_mut_secondaries_first`, so it is in effect.

## The protocol: the same rules on the code

Five kinds of test hold the code to the model.

- `kovan-mvcc/tests/commit_order.rs`, written schedules. Its storage and oracle
  (`tests/support/stage.rs`) run a hook before or after a named call, so a test stops one
  transaction at a step of the model and runs another inside it: a validation between a writer's
  `commit_ts` and its record, a whole commit inside each step of another, a read beside a holder
  that is asking for its `commit_ts`. The stage checks every change of a key as it is made: by the
  holder of the key's lock, above every record, the primary first (`HolderWrites`, `AddsNewest`,
  `PrimaryHeld`). The stage has no `read_at` of its own: its reads are the trait's provided one,
  the lock's call and then the records', with a hook at each.
- `kovan-mvcc/tests/read_at.rs` and `shuttle_read_at.rs`: a read's one call of its storage
  (`RL`, `RW`, `RD`). The in-memory storage's `read_at` and the provided one hand the same locks
  to the wait and answer the same; the wait runs before the records are read, with no guard held;
  a read waits for as long as the lock is held, and is in the read set whatever it found. The
  in-memory storage makes its two lookups in one call that no hook divides: under shuttle a read
  beside a commit meets the lock or the record at every change of thread between them.
- `kovan-mvcc/tests/commit_panics.rs`: a panic at each call a commit makes into its storage and its
  oracle, before the call and after it, for a commit that goes through, one that validates, one
  that is refused and one that meets a lock (`MV_panic`, `MV_panic_skew`). After each, every key
  is committed or none is, and nothing is left (`AllOrNothing`, `NoLeak`).
- `kovan-mvcc/tests/shuttle_commit.rs`: eleven programs of `MC_Mvcc.tla` on a `KovanMVCC` under
  shuttle, each transaction on a thread of its own (`skew`, `ring`, `mixed`, `tangled`,
  `tangled_three`, `own`, `lost_update`, `one_lock_holder`, `chain`, and `behind` and `readers`
  beside collections), 5,000 random schedules and 5,000 with few changes of thread each, with and
  without `recycle`. After every execution the history has a serial order (`SnapshotRead`,
  `FirstCommitterWins`, `SerialReads`), the stage's checks hold, every commit that failed names a
  key another transaction of the program writes (`RefusedForCause`), one of the writers committed
  (`OneCommits`) and nothing is left (`NoLeak`); a call that does not end runs into shuttle's step
  limit (`CommitEnds`, `ReadersEnd`). Three more tests run the oracle and the watermark
  (`TsIncreasing`, `WatermarkSound`).
- `pbt/ephyra/tests/mvcc_threads.rs`: generated programs of reads and writes at every level on two
  to four threads beside a collector, each history with a serial order.

Each wrong rule of the model that the code can hold, and some that only the code can, was put into
the code, one at a time, and the tests named here failed:

| the wrong rule | tests that failed |
|---|---|
| `lock_not_looked_at` | `commit_order::a_writer_without_its_record_is_seen_by_its_lock` |
| `records_before_lock` | `commit_order::a_commit_between_the_two_looks_is_seen` |
| `looks_before_ts` | `commit_order::a_commit_made_while_commit_ts_is_taken_is_seen` |
| `stamp_after_ts` | `commit_order::a_holder_that_is_taking_its_commit_ts_goes_above`, `commit_order::a_read_beside_a_stamping_holder_repeats` |
| `stamping_passed_over`, `stamping_refused` | `commit_order::a_holder_that_is_taking_its_commit_ts_goes_above` |
| `given_ts_ignored` | `commit_order::a_holder_that_is_taking_its_commit_ts_goes_above`, `commit_order::a_read_beside_a_stamping_holder_repeats`, `percolator::a_word_is_settled_once` |
| `lost_race_passed_over` | `commit_order::a_holder_that_was_quicker_is_judged_by_its_own` |
| `undecided_passed_over` | `commit_order::an_undecided_holder_below_refuses` |
| `foreign_passed_over` | `commit_order::a_lock_of_another_database_refuses` |
| `one_look_at_records` | `commit_order::a_collection_hides_no_commit` |
| `floor_ignored` | `commit_order::a_collection_hides_no_commit` |
| `floor_before_look` | `commit_order::a_collection_between_the_two_looks_hides_no_commit` |
| `none_refused` | `commit_order::a_key_first_committed_above_commit_ts_is_good` |
| `ssi_latest_record` | `model_findings::a_rollback_record_does_not_hide_a_commit_from_ssi` |
| `failed_word_kept`, `unregister_first` | `commit_order::a_refused_transaction_refuses_nobody` |
| `own_lock_refused`, `commit_keeps_entry` | `commit_order::a_key_read_and_written_commits` |
| `refuse_any_lock` | `commit_order::of_two_that_find_each_others_lock_one_commits`, `shuttle_commit::skew` |
| `age_rule` | `shuttle_commit::tangled` |
| `undecided_waited_for`, `wait_any_lock` | `commit_order::a_commit_ends_beside_a_stopped_one` |
| `validate_after_primary`, `secondaries_first`, `rollback_unlocks_first`, `rollback_keeps_data`, `secondary_keeps_lock`, `rollback_writes_record` | `commit_order::a_refused_commit_leaves_nothing` |
| `rollback_deletes_range` | `commit_order::a_refused_commit_leaves_nothing`, `version_store::any_order` |
| `panic_leaves_locks`, `panic_rolls_back`, `forward_puts_twice` | `commit_panics::a_commit_is_whole_or_gone_at_every_call` |
| `panic_keeps_entry`, `unshielded_abandon` | `commit_panics::a_storage_that_keeps_panicking_ends_no_process` |
| `forward_keeps_writer`, `refuse_keeps_writer` | `commit_panics::a_struck_commit_ends_its_writer` |
| `skip_newer_commit`, `check_before_lock`, `conflict_keeps_locks` | `commit_order::a_commit_between_check_and_lock_is_seen` |
| `prewrite_keeps_locks` | `commit_order::a_prewrite_that_meets_a_lock_gives_back_what_it_took` |
| `lock_get_then_insert` | `shuttle_commit::one_lock_holder`, `shuttle_commit::lost_update` |
| `provided_ignores_lock`, `provided_skips_wait`, `wait_skipped`, `read_passes_at_its_ts` | `commit_order::a_read_waits_for_a_commit_at_or_below_it` |
| `provided_ignores_lock`, `provided_waits_for_later`, `provided_passes_at_its_ts`, `provided_drops_the_waits_error`, `provided_skips_wait` | `read_at::the_provided_read_at_hands_a_lock_at_or_below_the_timestamp_to_the_wait` |
| `provided_records_first`, `provided_reads_before_wait`, `provided_drops_the_waits_error` | `read_at::the_provided_read_at_looks_at_the_lock_before_the_records` |
| `own_ignores_lock`, `own_waits_for_later`, `own_passes_at_its_ts`, `own_drops_the_waits_error`, `own_skips_wait` | `read_at::the_storages_own_read_at_hands_a_lock_at_or_below_the_timestamp_to_the_wait` |
| `own_ignores_lock`, `own_waits_for_later`, `own_passes_at_its_ts`, `read_data_column` | `pbt/ephyra/tests/mvcc.rs`: `a_storage_answers_what_two_sorted_maps_would` |
| `own_records_first` | `shuttle_read_at::shuttle_a_read_beside_a_commit_meets_the_lock_or_the_record` |
| `own_waits_under_its_guard`, `own_reads_before_wait` | `read_at::the_storages_own_read_at_waits_before_the_records_with_nothing_held` |
| `provided_reads_before_wait` | `read_at::the_provided_read_at_waits_before_the_records_with_nothing_held` |
| `own_ignores_lock`, `own_skips_wait` | `read_at::a_read_that_meets_a_lock_asks_its_backoff_looks_again_and_reads` |
| `relook_ignores_lock` | `read_at::a_read_waits_for_as_long_as_the_lock_is_held` |
| `read_untracked`, `giveup_untracked` | `read_at::a_serializable_read_is_validated_whatever_it_found` |
| `read_is_two_calls` | `read_at::a_read_is_one_call_of_the_storage` |
| `own_drops_the_waits_error`, `wait_skipped`, `giveup_answers_none` | `read_at::a_read_that_gives_up_reads_nothing_and_names_the_key_and_the_holder` |
| `read_passes_stamping` | `commit_order::a_read_beside_a_stamping_holder_repeats` |
| `read_waits_for_open`, `read_waits_for_above`, `read_data_column`, `drop_keeps_entry` | `commit_order::a_read_passes_a_holder_that_commits_above_it` |
| `wait_keeps_first_lock` | `commit_order::a_read_that_waited_looks_at_the_lock_again` |
| `provided_waits_for_later`, `relook_waits_for_later` | `commit_order::a_read_passes_a_lock_taken_after_its_timestamp` |
| `giveup_answers_none` | `model_findings::a_read_that_gives_up_on_a_lock_says_so`, `commit_order::a_read_gives_up_when_its_backoff_says_so` |
| `read_waits` | `commit_order::a_read_gives_up_when_its_backoff_says_so` |
| `cap_returns_now` | `safe_read_watermark::external_apply_pins_below_inflight_writer` |
| `ext_commit_unregisters` | `safe_read_watermark::external_apply_pins_below_inflight_writer`, `commit_order::a_commit_ends_its_writer`, `commit_panics::a_struck_commit_ends_its_writer` |
| `commit_keeps_writer`, `empty_commit_keeps_writer` | `commit_order::a_commit_ends_its_writer` |
| `gc_keeps_latest_record` | `model_findings::gc_writes_keeps_the_commit_under_a_rollback_record` |
| `gc_keeps_latest_data` | `model_findings::gc_data_keeps_the_committed_data_under_a_prewrite` |
| `register_after_ts`, `begun_unbounded` | `model_findings::a_gc_watermark_taken_while_a_transaction_begins_stays_below_it`, `shuttle_commit::a_watermark_stays_below_a_transaction_that_begins_beside_it` |
| `walk_only` | `shuttle_commit::a_watermark_stays_below_a_transaction_that_begins_beside_it` |
| `pin_without_word` | `held_horizon::an_answer_is_held_after_its_writer_is_applied`, `held_horizon::an_answer_is_held_after_its_writer_committed_without_external_apply` |
| `pin_without_zero` | `percolator::horizon_tests::a_watermark_taken_while_a_transaction_asks_collects_nothing` |
| `pin_stores_answer` | `held_horizon::every_answer_of_a_transaction_stays_held` |
| `gc_first_walk_only`, `gc_no_inflight_walk` | `held_horizon::a_watermark_waits_for_a_writer_in_flight` |
| `gc_no_second_walk` | `percolator::horizon_tests::a_writer_applied_between_the_walks_leaves_the_answer_held` |
| `gc_inflight_first` | `percolator::horizon_tests::a_writer_that_registers_after_the_walk_of_the_writers_was_met_before` |
| `gc_epoch_first` | `percolator::horizon_tests::a_first_writer_registered_after_the_call_began_is_waited_for` |
| `issued_not_raised` | `commit_panics::a_begin_whose_oracle_panics_leaves_no_entry`, `shuttle_commit::a_watermark_stays_below_a_transaction_that_begins_beside_it` |
| `begin_keeps_entry` | `commit_panics::a_begin_whose_oracle_panics_leaves_no_entry` |
| `unregister_never` | `percolator::a_writer_nobody_registered_is_not_looked_for`, `safe_read_watermark::external_apply_pins_below_inflight_writer` |
| `oracle_load_store` | `shuttle_commit::timestamps_are_unique_and_grow`, `shuttle_commit::transactions_take_their_timestamps_in_order` |
| `prewrite_failure_keeps_writer` | `safe_read_watermark::commit_failure_unregisters_defensively` |
| `drop_keeps_writer` | `commit_order::a_dropped_transaction_ends_its_writer` |
| `rollback_as_conflict`, `check_above_start_only` | `model_findings::a_write_over_a_rollback_record_at_or_after_its_start_says_so` |

`own_lock_refused` is two changes at once, and each of them alone changes no answer
(`own_lock_test_dropped`, `own_stamp_not_strict`): a validation passes its own lock by the test for
it, and without that test by its own stamp, which is its `commit_ts` and not below it. Every test
of `commit_order.rs` and `commit_panics.rs` and the program `own` pass with either.
`spin_unbounded`, a pacing that never reaches its cap, is not in the table: with it
`safe_read_watermark::ttas_bounded_returns_promptly_under_persistent_writer` does not end, and was
stopped after 240 seconds. The thread property was given ten of the wrong rules, five runs each:
eight failed its first run (`lock_not_looked_at`, `undecided_passed_over`, `skip_newer_commit`,
`check_before_lock`, `read_ignores_lock`, `lock_get_then_insert`, `validate_after_primary`,
`gc_keeps_latest_data`), and `stamp_after_ts` and `walk_only` none: their windows are a few
instructions wide, and the written schedule and the shuttle test of the table are what catch
them. (`read_ignores_lock` was the transaction's own look at the lock; since `read_at` it is
`own_ignores_lock` and `provided_ignores_lock`.) `own_records_first` failed the thread
property's first run too, and none of the programs of `shuttle_commit.rs`: its own shuttle test
is what catches it every time.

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
- `read_committed` and `read_at` that find no commit look at the floor once more, after the walk
  (`value_at`, `Chain::floor`). A floor above 0: a collection took records of the key, the commit
  of the read's timestamp may be among them, and the read answers that its versions were
  collected. `get_latest_commit` and `get_latest_write` answer what the lists hold, and the
  caller has `gc_floor` to ask.

Beside the lists the model keeps the store as its callers see it: the records by `commit_ts` and the
data by `start_ts`, two sets that change in one step, where a call takes effect. Each read collects
the answers they give from its first step to its last. It keeps a third set too, the records as
they would be had no collection cut any, and the greatest `commit_ts` under which a collection
found records to take: a read's "no value" is checked against the first, its "collected" against
the second, neither against the floor the code compares.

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
- `NoSilentMiss`: a `read_committed` that answers "no value" for want of a commit had a moment,
  since it began, at which the key held no commit at or below its timestamp, the collected ones
  counted. A read that finds none looks at the floor after its walk: above 0, a collection took
  records of the key, and the read answers that its versions were collected. That holds under a
  Rollback record put over the commit a collection kept too, which hides that commit
  (`VS_rolled_kept`).
- `NoFalseAlarm`: it answers so only after a collection kept a commit with records behind it to
  take: a collection that finds nothing to take leaves the floor. A read the contract covers
  never does (`NoToldW` is an invariant of
  `VS_protocol` and `VS_waited`).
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
| `VS_mut_none_without_floor` | a read that finds no commit answers "no value" whatever the floor, as in 0.2.6 | `NoSilentMiss` broken |
| `VS_mut_floor_from_walk` | it asks the floor its walk loaded after the head, not the floor after the walk | `NoSilentMiss` broken |
| `VS_mut_floor_after_release_read` | a collection raises the floor when it is done (`floor_after_release`, without jumps) | `NoSilentMiss` broken |
| `VS_mut_floor_without_cut` | a collection raises the floor before it looked for records to take | `NoFalseAlarm` broken |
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
`NoLongJumpW`); a read finds no commit under a floor above 0
(`VS_wit_told`, `NoToldW`).

## The version store: configurations

Each thread's calls: `D3` puts data at `start_ts` 3, `d3` deletes it, `P5:3` puts a Put's record at
`commit_ts` 5 that names `start_ts` 3, `X8` a Delete's at 8, `R6` a Rollback's at 6; `W5` reads the
latest record at or below 5, `C5` the latest commit, `V5` its value (`read_committed`), `G3` the
data at 3; `gw5` and `gd5` collect records and data at watermark 5. The seed's versions are named by
their `commit_ts`, Puts unless marked. "All" is every safety property but `DataKept` and
`AheadOfCuts`, which need the contract; the configurations without a read leave `NoSilentMiss`
and `NoFalseAlarm` out, which only a read can break.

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
| `VS_left_out` | `gw9`; `V3 V1`; `V8` | 2, 4, 6, 8 | all |
| `VS_left_out_put` | `gw7`; `X3`; `V3`; `V1` | 2, 4, 6 | all |
| `VS_first` | `gw7`; `V3`; `D7 P8:7` | 6 | all |
| `VS_rolled_kept` | `gw7 R6`; `V7`; `V5` | 2, 4, 6 | all |
| `VS_waited` | `gw5 gw7`; `V5 V1`; `V3 V7`, under `Contract` | 2, 4, 6 | all, `DataKept`, `AheadOfCuts`, `NoToldW` |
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


## The lock of a key (`Locks.tla`)

`LockTable::try_lock` and `InMemoryStorage::put_lock` take a lock by one function, `claim`
of `lock_table.rs`. In a commit a transaction locks each key once (`PL` of `Mvcc.tla`), and
the model of the protocol goes no further. The public calls allow more: a transaction may
lock a key it holds, to put a new record on its lock, and any caller may release any lock
(`LockTable::unlock`, `Storage::delete_lock`). `Locks.tla` is that: transactions that claim
one key several times, and a releaser that takes whatever lock is there. Each step is one
call of the map, which is linearizable (`../hopscotch`).

A claim is the map's `insert_if_absent` (`LK1`): a free key is the claimant's, a key of
another is refused. A claimant that finds its own lock puts the new record with `replace_if`
(`LK2`), which writes only over a lock that is still its own. Between the two calls the lock
may have been released and the key taken by another: then the claim is refused as at `LK1`.
Released and still free, the key is claimed again at `LK1`.

| property | says |
|---|---|
| `HolderHolds` | a transaction that was answered `Ok` holds the key until somebody releases it |
| `OneHolder` | no two transactions are answered `Ok` for the key with no release between |
| `Termination` | every claim ends once the releases do |

| configuration | what it runs | result |
|---|---|---|
| `LK_relock` | two transactions, two claims each, two releases | passes, 631 distinct states |
| `LK_three` | three transactions, three claims each, three releases | passes, 26,068 distinct states |
| `LK_mut_relock_overwrites` | the second lock put with a plain insert, as in 0.2.6 | `HolderHolds` broken, a trace of 9 states |
| `LK_wit_claim_again` | witness: a second lock finds the key released and claims it again | `NoClaimAgainW` broken, the arm is reached |

The mutation's trace is the defect (D-6 of `autospec/kovan-mvcc`): transaction 1 holds the
key and finds its own lock at `LK1`; the lock is released; transaction 2 claims the free key
and is answered `Ok`; transaction 1's insert puts its record over the lock of 2, and both
were answered `Ok`.

On the code, `tests/shuttle_lock_table.rs` runs `LK_relock`'s two claimants and its release
against `LockTable` and against `InMemoryStorage` (`shuttle_a_second_lock_overwrites_no_other_*`,
2,000 runs of each of two schedulers). With the plain insert put back in `claim` both fail:
"transaction 2 was given the key and released nothing". The two arms of `LK2` that need
another thread between the two calls have unit tests in `lock_table.rs`, which do that
thread's part at a hook between them.

## The end that cannot take its entry out (`Ended.tla`)

A transaction leaves the active registry by a call of the map (`UR` and `DR1` of `Mvcc.tla`).
That call pins, and on a thread that gets no kovan thread ID, every one of the 65,536 being
in use, the pin panics: in 0.2.6 the entry stayed for good and no watermark passed its
`start_ts` again (D-11 of `autospec/kovan-mvcc`). The unwinding now drops an `Ending`, which
calls `mark_ended`: it stores `ENDED`, above every timestamp, into the transaction's own word
(`EN1`) and then sets the registry's flag (`EN2`). Neither pins. A walk of the registry that finds the flag sweeps
first: it clears the flag (`SW0`), collects the marked entries (`SW1`) and removes each with
`remove_if`, while it is still marked (`SW2`). The walk for the least start (`WK1`) reads a
marked entry as `ENDED`, which lowers no answer; an answer of `ENDED` itself can only be made
of marked entries, and is taken again without them.

`Ended.tla` is that: transactions that end by a removal or by the mark, walkers that sweep
and answer the least start, a last walker that begins when every other thread is done, and
the embedder's thread, which registers the id of a transaction that is over again by hand
(`ActiveTxnRegistry::register` stores into the word of an entry that is there) and
unregisters it. Each step is one call of the map or one load or store of a word, and a walk
reads an entry at a time, in any order.

| property | says |
|---|---|
| `WatermarkSound` | no walk answers above the start of a transaction that was open from its first step to its last, and none answers "no transaction" beside one |
| `PassesTheEnded` | no walk answers the start of a transaction that was over before the walk began |
| `AnswerIsAStart` | a walk answers a start or none, never the mark |
| `Swept` | once every thread is done and one more walk has run, no marked entry is in the map |
| `HandStays` | an entry registered by hand stays, at its timestamp, until it is unregistered by hand |
| `Termination` | every end and every walk ends |

| configuration | what it runs | result |
|---|---|---|
| `EN_ended` | three transactions, two of them ending by the mark, a walk beside them and the last walk | passes, 21,492 distinct states |
| `EN_hand` | two transactions ending by the mark, a walk, the embedder's thread and the last walk | passes, 14,532 distinct states |
| `EN_two_sweeps` | two transactions ending by the mark, two walks at once and the last walk; no liveness | passes, 694,190 distinct states |
| `EN_mut_ended_stays` | the unwinding leaves the entry as it is, as in 0.2.6 | `PassesTheEnded` broken, a trace of 10 states |
| `EN_mut_flag_before_mark` | the flag set before the word is marked | `Swept` broken, a trace of 35 states |
| `EN_mut_sweep_clears_last` | the sweep clears the flag after its removals | `Swept` broken, a trace of 42 states |
| `EN_mut_ended_is_least` | a walk that found only marked entries answers the mark | `AnswerIsAStart` broken, a trace of 13 states |
| `EN_mut_sweep_removes_any` | the sweep removes what it collected with a plain remove | `HandStays` broken, a trace of 12 states |
| `EN_wit_exact` | witness: a walk finds only marked entries and is taken again | `NoExactW` broken, the arm is reached |
| `EN_wit_late_hand` | witness: an entry a sweep collected is registered again by hand before its `remove_if` | `NoLateHandW` broken, the case is reached |

The two orders are what the flag rests on. The mark comes before the flag, and the flag is
cleared before the walk: a sweep that clears a flag finds every mark stored before it was
set, and a mark stored behind the sweep's walk sets the flag again. `EN_mut_flag_before_mark`
and `EN_mut_sweep_clears_last` each leave a marked entry in the map with the flag clear, which
no later walk takes out.

An id registered by hand while its transaction is still ending goes with that end, by the
removal or by the mark, as it did before: the model's embedder waits for the end.

On the code, `tests/no_id.rs` hands out every thread ID and ends a reader, a transaction with
a buffered write and one with a buffered delete on a thread without one, by a drop and by a
commit: the registry is empty, the watermark is above their starts, and the key takes a new
commit. The unit tests of `percolator/registry.rs` have the single steps: the mark without the flag,
the sweep, and at a hook between `SW1` and `SW2` the two cases that need another thread there
(an entry marked behind the walk, and one registered again by hand).

## Code map

### `Ended.tla`

| label | function | step |
|---|---|---|
| `E0` | `Txn::commit`, `Txn::drop` | the transaction's last read is over |
| `UR` | `ActiveTxnRegistry::unregister` | the map's `remove` (`UR` and `DR1` of `Mvcc.tla`) |
| `EN1` | `Ending::drop`, `ActiveTxnRegistry::mark_ended` | `ENDED` stored into the transaction's word |
| `EN2` | `mark_ended` | the registry's flag set |
| `LV` | `ActiveTxnRegistry::live` | the flag loaded |
| `SW0` | `ActiveTxnRegistry::sweep` | the flag cleared |
| `SW1` | `sweep` | the walk that collects the marked entries, an entry a step |
| `SW2` | `sweep` | `remove_if` of each, only while it is marked |
| `WK0`, `WK1` | `ActiveTxnRegistry::least_of` | the walk for the least start, an entry a step |
| `WK2` | `ActiveTxnRegistry::least` | an answer of `ENDED` is taken again, without the marked entries |
| `WK3` | `least` | the answer |
| `H0`, `H1` | `ActiveTxnRegistry::register`, `unregister` | the embedder's registration by hand of an id whose transaction is over, and its removal |

`SW3`, `ENa` and `ENb` are steps of the mutations only.

### `Locks.tla`

| label | function | step |
|---|---|---|
| `LK1` | `claim`, again when `LK2` found the key released | the lock's `insert_if_absent` |
| `LK2` | `replace_own` | the lock's `replace_if`, over the transaction's own lock only |

### `Mvcc.tla`

One row a label. `Txn` and `ActiveTxnRegistry` each have a `stamp_of`: the transaction's hands the
registry's one the timestamp to take. There is no `RB3`: a refused commit wrote its Rollback record
there before 0.2.7.

| label | function | code | step |
|---|---|---|---|
| `BG0` | `begin_with_isolation`, `ActiveTxnRegistry::enter` | `percolator.rs`, `percolator/registry.rs` | the registry's insert of the word, its bound `issued` |
| `BG1` | `begin_with_isolation`, `take_timestamp`, `get_timestamp` | `percolator.rs`, `timestamp_oracle.rs` | `start_ts`, the counter's fetch-add, `issued`'s fetch-max |
| `BG1b` | (`oracle_load_store`) | | the store of the value loaded |
| `BG2` | `begin_with_isolation` | `percolator.rs` | `start_ts` in the word's `begun`, in place of the bound |
| `OP` | `write`, `delete`, `read` | `percolator.rs` | the thread's own work: the buffer, a read of a buffered key, a Repeatable Read or Serializable `read_ts` |
| `XR1` | `InflightWriteRegistry::register` (the embedder) | `percolator/registry.rs` | the registry's insert |
| `XR2` | the same | `percolator/registry.rs` | the epoch's fetch-add |
| `RO` | `read`, `take_timestamp` | `percolator.rs` | ReadCommitted's `read_ts` |
| `RL` | `read`, `Storage::read_at`; `wait_for`, `lock_below`, `get_lock` | `percolator.rs`, `storage.rs` | the key's lock loaded: by `read_at` at the read's start, by `wait_for` after each wait |
| `RH` | `wait_for`, `stamp_of`, `DefaultBackoff::backoff` | `percolator.rs`, `backoff.rs` | the word of the lock's holder: read on, settle it, look again, or give up: `Err(LockConflict)` |
| `RW` | `read_at`, `read_committed` (after a wait), `value_at`, `Chain::latest_commit`, `Chain::floor` | `storage.rs`, `versions.rs` | the latest Put or Delete at or before `read_ts`; with none, the key's floor |
| `RD` | the same, `Chain::value_of` | `storage.rs`, `versions.rs` | the value beside the record, or the data at the record's `start_ts`, or None |
| `RK` | none: `MV_mut_read_records_first` alone | | the lock, looked at after the records |
| `DR2` | `Drop for Txn` | `percolator.rs` | a transaction whose commit never ran: the in-flight registry's removal |
| `DR1` | `Drop for Txn` | `percolator.rs` | then the active registry's |
| `CM0` | `commit`, `commit_registered` | `percolator.rs`, `percolator/commit.rs` | the return of a commit without writes |
| `PL` | `prewrite` pass 1, `put_lock` | `percolator/commit.rs`, `storage.rs` | the lock's `insert_if_absent` |
| `PL2` | (`lock_get_then_insert`) | | the insert, after a get that found no other lock |
| `PC` | `prewrite` pass 2, `get_latest_write` | `percolator/commit.rs`, `storage.rs` | the latest record against `start_ts` |
| `PD` | `prewrite` pass 3, `put_data` | `percolator/commit.rs`, `storage.rs` | the data at `start_ts` |
| `PF` | `prewrite`, `unlock` | `percolator/commit.rs` | a lock taken released, in the order taken |
| `RBP` | `commit_registered` | `percolator/commit.rs` | the in-flight registry's removal after a failed prewrite |
| `ST` | `commit_registered` | `percolator/commit.rs` | STAMPING in the word |
| `CT` | `commit_registered`, `TxnWord::settle`, `take_timestamp` | `percolator/commit.rs`, `percolator/registry.rs`, `percolator.rs` | a timestamp for its own word, `issued`'s fetch-max |
| `SW` | `TxnWord::settle` | `percolator/registry.rs` | the word's compare-exchange from STAMPING to it |
| `SK` | `validate`, `validate_key`, `get_lock` | `percolator/commit.rs`, `storage.rs` | the lock of a key of the read set |
| `SH` | `validate_key`, `stamp_of` | `percolator/commit.rs`, `percolator.rs` | the word of the lock's holder |
| `GT` | `ActiveTxnRegistry::stamp_of`, `TxnWord::settle`, `take_timestamp` | `percolator/registry.rs`, `percolator.rs` | `CT` for the holder, by a validation or a read |
| `GW` | `TxnWord::settle` | `percolator/registry.rs` | `SW` for the holder |
| `SG` | `validate_key`, `holds` | `percolator/commit.rs` | the lock again, its holder without a word |
| `SR` | `validate_key`, `validate_under`, `get_latest_commit` | `percolator/commit.rs`, `storage.rs` | the key's latest commit, and the latest at or below `commit_ts` |
| `SF` | `validate_under`, `gc_floor` | `percolator/commit.rs`, `storage.rs` | the key's floor, after a second look that found no commit |
| `CP1` | `commit_primary`, `get_lock` | `percolator/commit.rs`, `storage.rs` | the primary's lock, its own |
| `CP2` | `commit_primary`, `put_write` | `percolator/commit.rs`, `storage.rs` | the primary's record: the commit |
| `CP3` | `commit_primary`, `delete_lock` | `percolator/commit.rs`, `storage.rs` | the primary's lock deleted |
| `CS1` | `commit_secondaries`, `put_write` | `percolator/commit.rs`, `storage.rs` | a secondary's record |
| `CS2` | `commit_secondaries`, `holds` | `percolator/commit.rs` | its lock loaded |
| `CS3` | `commit_secondaries`, `delete_lock` | `percolator/commit.rs`, `storage.rs` | its lock deleted when its own |
| `CE` | `commit_registered`, `end_inflight` | `percolator/commit.rs` | the in-flight registry's removal outside external-apply mode |
| `UR` | `commit` | `percolator.rs` | the active registry's removal, once the commit or its rollback is done |
| `URX` | `commit` | `percolator.rs` | the same, of a commit whose writes the embedder applies next |
| `XA` | `mark_txn_applied` (the embedder) | `percolator.rs` | the in-flight registry's removal after the apply |
| `SA` | `refuse` | `percolator/commit.rs` | OPEN in the word |
| `RB0` | `refuse` | `percolator/commit.rs` | the in-flight registry's removal |
| `RB1` | `refuse`, `holds` | `percolator/commit.rs` | a buffered key's lock loaded |
| `RB2` | `refuse`, `delete_data` | `percolator/commit.rs`, `storage.rs` | its data at `start_ts` deleted |
| `RB4` | `refuse`, `delete_lock` | `percolator/commit.rs`, `storage.rs` | its lock deleted, last |
| `PX` | `Drop for Txn`, `abandon`, `recorded` | `percolator.rs`, `percolator/commit.rs` | the primary's record decides what a panic left |
| `FW1` | `abandon`, `holds` | `percolator/commit.rs` | a buffered key's lock loaded |
| `FW2` | `abandon`, `recorded`, `put_write` | `percolator/commit.rs`, `storage.rs` | its record written unless it is there |
| `FW3` | `abandon`, `delete_lock` | `percolator/commit.rs`, `storage.rs` | its lock deleted |
| `HZ0` | `KovanMVCC::safe_read_ts` (the embedder's `oracle_now`); `begin_with_isolation`, `ActiveTxnRegistry::enter` of a transaction that asks | `percolator.rs`, `percolator/registry.rs` | `oracle_now` from the oracle; or the transaction's entry, begun at `issued` |
| `HZ1` | `min_ts` | `percolator/registry.rs` | the epoch loaded |
| `HZ2` | `min_ts` | `percolator/registry.rs` | the walk's start |
| `HZ3` | `min_ts` | `percolator/registry.rs` | the walk's end |
| `HZ4` | `min_ts`, `horizon` | `percolator/registry.rs` | the epoch again, the merge; the answer, or a spin |
| `HB1` | `begin_with_isolation`, `take_timestamp` | `percolator.rs` | the `start_ts` of a transaction that asks, `issued`'s fetch-max |
| `HB2` | `begin_with_isolation` | `percolator.rs` | `start_ts` in its word's `begun`, in place of the bound |
| `HP0` | `Txn::safe_read_ts` | `percolator.rs` | the word loaded, 0 stored in its place, the fence |
| `HP2` | `Txn::safe_read_ts` | `percolator.rs` | the least of the answer and what the word held, stored |
| `HR` | `read_committed` (the embedder's read at an answer) | `storage.rs` | a key read at an answer, a step here; its own steps are `Versions.tla`'s |
| `HE` | `Drop for Txn`, `ActiveTxnRegistry::unregister` | `percolator.rs`, `percolator/registry.rs` | the entry's removal |
| `GC0` | `gc_watermark`, `min_active_ts` | `percolator.rs`, `percolator/registry.rs` | `issued` loaded, the walk's start |
| `GC1` | `min_active_ts`, `gc_watermark` | `percolator.rs`, `percolator/registry.rs` | the walk's end, the least of the two |
| `GE` | `gc_watermark`, `used` | `percolator.rs`, `percolator/registry.rs` | `insert_epoch` loaded after the first walk: at 0 the first walk's answer is the watermark |
| `GF0` | `watermark_under_horizons`, `min_ts` | `percolator.rs`, `percolator/registry.rs` | the walk of the writers in flight, its start; `min_ts`'s passes are one walk here |
| `GF1` | `watermark_under_horizons`, `min_ts` | `percolator.rs`, `percolator/registry.rs` | its end, and the fence |
| `GA0` | `watermark_under_horizons`, `min_active_ts` | `percolator.rs`, `percolator/registry.rs` | the second walk of the active registry, its start |
| `GA1` | `watermark_under_horizons`, `min_active_ts` | `percolator.rs`, `percolator/registry.rs` | its end, the least of the three answers |
| `GC2` | `gc_writes` of the storage and of the chain | `storage.rs`, `versions.rs` | one key's records, a step here; its own steps are `Versions.tla`'s |
| `GC3` | `gc_data` of the storage and of the chain | `storage.rs`, `versions.rs` | one key's data, a step here; its own steps are `Versions.tla`'s |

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
| `RC` | `value_at`, `Chain::floor` | a read that found no commit: the floor loaded after the walk |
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
configuration, one for a violation, at low priority on a 16-core machine): 207 of 207
configurations match `EXPECTED.txt`, in 2,833 s of TLC time, 2,466 s for the 129 of `Mvcc.tla`,
348 s for the 64 of `Versions.tla`, 4 s for the 4 of `Locks.tla` and 15 s for the 10 of
`Ended.tla`. The run before it, of 188 configurations, took 2,329 s on the same machine; those
188 take 2,469 s in this run and the 19 new ones 364 s, 298 s of it `MV_mut_gc_inflight_first`
on one worker. Of the 188, 186 reach the number of states they reached then: the held horizon
adds no state to a configuration that does not turn it on. `MV_mut_spin_unbounded` and
`VS_mut_frozen_waited_for`, which break a liveness property, stop at another count, with
another trace (below).

Of `Mvcc.tla` the largest passing ones are `MV_rw` (15,825,532 distinct states, 119 s),
`MV_gc_any_validation` (11,297,712, 73 s), `MV_si` and `MV_inert_secondaries_first` (9,667,304
each, 76 s and 71 s), `MV_gc_validation` (9,510,190, 61 s) and `MV_ext` (8,060,154, 54 s). The
longest runs that break a property are `MV_mut_floor_before_look` (8,278,747 distinct states,
383 s), `MV_mut_floor_ignored` (8,099,143, 383 s) and `MV_mut_one_look_at_records` (7,216,204,
333 s), on one worker each: their traces need two commits of one key and a collection between
two steps of the validation. `MV_wit_floor_refusal` reaches its refusal after 1,686,179 distinct
states (71 s).

Of the held horizon's configurations the largest passing one is `MV_pin_two` (two
transactions that ask, 2,780,752 distinct states, 24 s); `MV_pin`, `MV_pin_native`,
`MV_pin_again`, `MV_pin_passes` and `MV_live_pin` have 32,507 to 63,985 and take 2 s or 3 s
each. Eight of the nine mutations break `PinnedRead` within 63,805 distinct states and 4 s.
`MV_mut_gc_inflight_first` (the walk of the writers before the first walk of the active
registry) breaks it after 4,035,311 distinct states (298 s), with a trace of 45 states: a
writer that began before the transaction registers in flight during the collector's walk of
the writers, the transaction asks after the collector's walk of the active registry read its
word, and the writer is dropped before that walk ends.

Of `Versions.tla` the largest passing ones are `VS_replace_cut` (5,402,078 distinct states,
45 s), `VS_jumps` (3,262,300, 36 s), `VS_data` (3,181,996, 27 s), `VS_order` (2,129,473, 22 s)
and `VS_far` (1,665,054, 16 s). The longest run that breaks a property is
`VS_mut_rollback_end_alone` (173,490 distinct states, 13 s); every other mutation and witness
of the store ends within 4 s.

Of `Locks.tla` the larger passing one is `LK_three` (26,068 distinct states, 2 s);
`LK_mut_relock_overwrites` breaks `HolderHolds` after 233 distinct states, with a trace of 9.

Of `Ended.tla` the largest is `EN_two_sweeps` (694,190 distinct states, 4 s); `EN_ended` and
`EN_hand`, which check the liveness property too, take 3 s and 1 s, and no mutation or witness
more than 1 s.

The traces of the six configurations that break a liveness property are not the same behaviour in
every run (`MV_mut_read_waits`, `MV_mut_secondary_keeps_lock`, `MV_mut_spin_unbounded`,
`MV_mut_undecided_waited_for`, `MV_mut_wait_any_lock`, `VS_mut_frozen_waited_for`). Of the 122
trace files the run before had, the 75 of `Mvcc.tla` differ from it as text: every state of
that model prints the held horizon's variables now. Whether each is the behaviour it was has
not been compared; each breaks the property `EXPECTED.txt` names, which the run checks. Of the
47 of `Versions.tla`, `Locks.tla` and `Ended.tla`, 46 are unchanged (`VS_mut_frozen_waited_for`
is the other), and 13 traces are new.
