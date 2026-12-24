# Confirmed defects: kovan-mvcc at db65b61 (pull requests #53 and #54)

Eleven defects, all reproduced through the crate's public API with no change to its source, all of
them on kovan 0.2.6 as well: `kovan-mvcc/src` and `kovan-map/src` are the same in both trees, so
none comes from the pull requests. Entries 1 to 6 and 8 are violations in the model too; 7, 9 and
10 were found by reading, 11 while entry 1 was being reproduced.

Snapshot isolation among transactions, and Serializable when every transaction runs at that level,
have no confirmed defect; what was checked there is in `summary.md`.

Setup of every reproduction: Linux 7.3.8 x86_64, rustc 1.100.0 (0ef1bc386 2026-11-09), `--release`, the crate
`autospec/kovan-mvcc/repro` (its tests depend on `kovan-mvcc` by path and use only its public
API). A test asserts what the crate documents and fails on the defect; `tests/controls.rs` has the
same steps without the trigger, and passes. Every count is over 20 runs a tree. All tallies, and
what each run printed: `repro/results/tally.txt`. Model checking: `spec/RESULTS.txt`; the
counterexamples, one line a step: `spec/counterexamples/`.

Line numbers are those of `kovan-mvcc/src/percolator.rs` unless another file is named.

Prior reports, searched for every entry: the repository's 4 issues (#50, #26, #23, #12), the texts
of pull requests #7, #9, #13, #16, #19, #21, #22, #32, #34, #41 and #52, `CHANGELOG.md`, the
regression ledger `docs/REGRESSIONS.md` (its entries R3 and R15 are on this crate and are other
defects), the README of the repository's own model (`proofs/tla/mvcc`), the comments and tests of
the crate. Review threads were not searched. None reports any of the eleven. The proof-coverage
audit of pull request #54, done in the same days by reading and with no run behind it, reports
entry 1 as its F-5, and the general cause of entry 11 as its F-8.

The two kinds of mutex in this crate are to be replaced by lock-free forms. Entry 3 is about what
the commit mutex guards, entries 7 and 9 about what the two mutexes of a key guard; entries 1, 5
and 11 are in the same function as the first, 4 and 8 decide what the collection behind the second
is given. What that means for the new code: `without-the-mutexes.md`.

---

## Entry 1: A panic inside commit() leaves the transaction's locks, data and registrations for good

- **Finding ID**: D-1
- **Source**: MC (`spec/MC_hunt_panic_commit.cfg`, `spec/MC_hunt_panic_drop.cfg`); first seen in
  code review. The proof-coverage audit reports the same defect as its F-5, by reading
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/percolator.rs:661`, `:900-908`

### Impact

When a call that `commit()` makes panics, nothing of the transaction is cleaned up. Its locks
stay: from then on every read of those keys waits through its whole backoff and answers
`LockConflict`, and every write of them fails, for as long as the store lives. Its registration
stays: `gc_watermark()` never passes its `start_ts` again, so no version written after it is ever
collected. When the panic comes after the commit point, the transaction is half there: its primary
key has the new value and its other keys are locked for good. The crate has no call that repairs
any of this.

### Trigger scenario

1. A transaction has buffered writes and its owner calls `commit()`.
2. A call that `commit()` makes panics: the oracle's `get_timestamp` (718), or a method of a
   `Storage` of the program's own.
3. The panic unwinds through `commit()`, and the `Txn` is dropped.
4. The caller catches the panic, or only that thread ends, and the program goes on.

How typical: `get_timestamp` answers a plain `u64` and `put_write` answers nothing, so an oracle
behind a network ("Raft, MultiPaxos, Paxos, oracle server", its document says) or a storage over a
device has only a panic to say that it failed. Thread pools and async runtimes catch the panics of
their tasks as a rule. The crate's own oracle and storage panic in one case only, a thread for
which kovan has no thread ID left; what that does is entry 11.

### Root cause

`commit` sets the flag that turns `Drop` off before its first step (660-667):

```rust
pub fn commit(mut self) -> Result<u64, MvccError> {
    self.committed = true;
    let result = self.commit_registered();
    self.active_txns.unregister(self.txn_id);
    result
}
```

`Drop` is the only cleanup when a call unwinds, and it does nothing for a committed transaction
(902). The failures `commit_registered` knows of call `rollback` themselves; an unwinding call
passes them by. No lock has a lifetime, and only its holder ever removes one.

The registration has the same gap in `Drop` itself, for a transaction that nobody commits: it is
removed (905) after `rollback` has returned (903). When the storage panics in that rollback, at its
first call (`get_lock`, 883) or later, the registration stays.

### Reproduction

Three tests show one consequence each: an oracle that panics in the commit, and a storage that
refuses the second record. Two more go through the whole commit: a storage and an oracle that panic
once, at the first point of the commit, then at the second, and so on, where each call has a point
before it does its work and one after it. One of the two commits goes through when nothing panics,
the other is refused by the validation and rolls back. After each panic the test asks the storage
for the locks, the registries for the transaction, and reads both keys. In the sixth test nobody
commits the transaction, and the storage panics in the rollback of its `Drop`.

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug1_commit_unwinds -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs of each of the six tests; on 0.2.6 20 of 20 |

Observed:

```
nobody uses the key and it stays locked: a read answers Err(LockConflict { key: [107],
  holder_txn: .. }), a write Err(LockConflict { key: [107], holder_txn: .. })
no transaction is open and the watermark is 3, the start of the one that panicked: a collection
  removed 0 of 1000 versions
half of the transaction can be read: a answers Ok(Some("new")), b Err(LockConflict { key: [98],
  holder_txn: .. })
D-1: a commit that goes through, a panic at each of its 28 points: locks left after 26, the
  watermark held after 28, the in-flight entry after 28, values after 14, half of the commit
  after 4
D-1: a commit that is refused, a panic at each of its 30 points: locks left after 24, the
  watermark held after 30, the in-flight entry after 14, values after 18, half of the commit
  after 0
no transaction is open and the watermark is 1, the start of the one that was dropped
```

Expected: before the commit point the transaction is rolled back, as when it is dropped; after it,
the rest of its records are written and its locks removed. In both cases it is unregistered.

Controls, reported separately (`tests/controls.rs`, `control_1_*`): the same transaction dropped
instead of committed, on both storages, a commit whose timestamp is late but arrives, the two-key
commit on the same storage without a failure, and both commits of the last two tests with a storage
and an oracle that never panic, which leave nothing: each passed in 20 of 20 runs, on both trees.

In the model: `MC_hunt_panic_commit` reaches a transaction that is over and still holds a lock
(`NoOrphanLock`), 15 steps, and `MC_hunt_panic_drop` one that was dropped and is still
registered (`NoOrphanActive`). `MC_fault`, in which any call of any transaction may panic, shows
what does not happen: the other transactions still read only whole, committed states. The recorded
run `traces/unwind-1.json` of the real code breaks the same property (`traces/RESULTS.txt`).

### Suggested fix

Four candidates, none tested in code. In each the caller still gets the panic.

| Fix | What is left after a panic | What changes for callers |
|---|---|---|
| A. The registrations always go, also when the rollback of `Drop` panics (a guard, not a line after it); rollback only before the primary's record is written (the audit's), with the change to `rollback` below | before the commit point nothing. After it the other keys keep their locks for good, so half of the commit can be read | the watermark moves again. A caller that caught a panic does not know whether the commit took effect, and has to read to find out |
| B. As A, and after the commit point `Drop` writes the records that are left and removes the locks | nothing at any point; the transaction is whole or not there (`MC_fixed_panic` in the model) | as A, and a panic can now come from a commit that took effect in full. The cleanup calls the storage while the thread unwinds: a storage that is still failing panics a second time, and the process ends, where today it goes on with the keys locked |
| C. The documents of `Storage` and `TimestampOracle` say that they must not panic | as today | nothing, but the traits give an implementation no other way to report a failure |
| D. `get_timestamp`, `put_write` and the others answer a `Result` | nothing: a failure is an error like any other | every implementation of the two traits has to change |

**A and B need a change in `rollback` as well.** It removes a key's lock (886), then the key's value
(887), and passes by a key it no longer holds locked (883-885). When the second call panics, inside
the rollback of a refused commit, the rollback of `Drop` finds no lock and leaves the value
(`MC_seeded_undo_lock_first`). It has to take the value first and give the lock back last. With
that, B leaves nothing for a panic at any one call, in `begin`, a read or a commit
(`MC_fixed_panic`, which has the fix of entry 2 too; `MC_fixed_panic_drop` for transactions that are
dropped). The version lists without a mutex want the same order (`without-the-mutexes.md`, section
4).

**Both have to ask the storage whether the commit happened.** A storage can write the primary's
record and panic before it returns. A flag set after that call says "not committed", and `Drop`
would roll back a committed transaction (`MC_seeded_undo_by_flag`). `Drop` has to look for the
primary's record: one at `commit_ts` with the transaction's `start_ts`. So the `Txn` has to keep its
`commit_ts`, which B needs for the other records as well. The fourth test goes through this point
too (`after put_write(a)`).

B is the only one of the first three that keeps "all or nothing" after a panic. Its risk of a second
panic can be bounded: with `std` by `catch_unwind` around each call of the cleanup, without `std`
not at all. A alone leaves the third test of this entry failing, and more: the watermark then passes
the transaction whose keys are still locked, so a collection can remove its primary's record, the
only thing that says that those keys belong to a commit (by reading, not modeled). Setting
`committed` later, with nothing else, is wrong: after the commit point `rollback` would remove the
locks and the data of the keys whose records are still to come. Every form uses maps, which pin, so
on a thread with no thread ID it runs into entry 11.

### Supporting evidence

- Developer intent: `tests/percolator_cleanup.rs`, "Dropping a transaction without committing must
  clean up locks so that subsequent transactions can access those keys"; the comment at 663-664,
  "Unregistered only now: until its data is committed or rolled back".
- Checked for a compensation: `rollback` looks for the transaction's own locks (883-885), but its
  only callers are the failure paths of `commit_registered` and `Drop`. `PrimaryLockMissing` and
  `PrimaryLockMismatch` are the errors for a lock that a resolver of dead transactions removed; the
  crate has none. A program that writes one has to go by the primary's record and not by its lock:
  the two change in two calls (839, 842), and a panic between them leaves a committed transaction
  whose primary is still locked (`MC_seeded_resolver_by_lock`; `MC_resolver` is the right form).
- Level: 0 (public API). No higher level was needed.

---

## Entry 2: A panic of the oracle inside begin() leaves a registration nobody owns

- **Finding ID**: D-2
- **Source**: MC (`spec/MC_hunt_panic_begin.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/percolator.rs:424-427`

### Impact

After one `begin()` whose oracle panicked, `gc_watermark()` stays where it was for as long as the
store lives. No version written from then on is ever collected, so memory grows with every write.

### Trigger scenario

1. A thread calls `begin()` or `begin_with_isolation()`.
2. The oracle panics: it has no other way to say that it has no timestamp.
3. The caller catches the panic, or only that thread ends, and the program goes on.

How typical: an oracle behind a network that is away for a moment, and a caller that tries again.
Not reachable with the crate's own oracle.

### Root cause

`begin_with_isolation` registers the transaction before it has its timestamp, on purpose, so that
no watermark passes it in between (424-427). The `Txn` whose `Drop` unregisters it is built at 435.
A panic between the two leaves the entry without an owner; its key is a random ID that only this
call knew, so the program cannot remove it through `active_txns()` either.

### Reproduction

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug2_begin_unwinds
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs; on 0.2.6 20 of 20 |

Observed:

```
no transaction is open, 1 is registered, and the watermark stays 2: a collection removed 0 of
  1001 versions
```

Expected: a `begin()` that failed leaves nothing registered.

Control (`control_2_*`): a transaction that began and was dropped; the watermark moves on and the
same collection removes all 1000 old versions: passed in 20 of 20 runs, on both trees.

In the model: `MC_hunt_panic_begin` (`NoOrphanActive`), 3 steps; the recorded run
`traces/unwind-1.json` breaks it too.

### Suggested fix

A small guard made right after the first `register`, which unregisters when it is dropped and is
forgotten once the `Txn` exists. In the model: `MC_fixed_panic`. Not tested in code.

### Supporting evidence

- Developer intent: `gc_watermark`'s document, "It is the least `start_ts` in the active registry",
  and `ActiveTxnRegistry::unregister`, "Unregister a transaction (on commit, rollback, or drop)".
- Level: 0.

---

## Entry 3: A Serializable commit misses a weaker-level commit whose record comes after its validation

- **Finding ID**: D-3
- **Source**: MC (`spec/MC_hunt_mixed.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/percolator.rs:688-710`, `:718`

### Impact

A transaction at `IsolationLevel::Serializable` commits although a value it read was replaced by a
commit with a smaller timestamp, and two Serializable transactions then disagree about the order of
the commits: no serial order explains what they answered. No error is reported. It takes a writer
at another level on the same keys, and `begin()` gives the default level, ReadCommitted.

### Trigger scenario

1. T, Serializable, reads `a`.
2. U, from `begin()`, writes `a` and commits: it holds the lock of `a` and has taken its `commit_ts`
   (say 5), and its record is not written yet.
3. R, Serializable, begins (6).
4. T writes `b` and commits: its validation finds no new record of `a`; it takes its `commit_ts`
   (7) and commits.
5. U's record is written, at 5.
6. R reads `a` with U's value and `b` without T's.

T read `a` before U wrote it, so T comes before U; R saw U and not T, so U comes before R and R
before T.

There is a second window: U's whole commit, from its first lock to its last record, between T's
validation and T's `commit_ts`. U's timestamp is below T's in both.

How typical: any program that mixes levels on the same keys. The first window is the time between
U's `commit_ts` and its record: a fraction of a microsecond with the local oracle and one key,
longer with many keys, a network round trip with an oracle that is elsewhere. The second is the time
of T's own request for a timestamp, nanoseconds or a round trip.

### Root cause

Only Serializable transactions take `ssi_commit_lock` (688). The validation looks for records
(698-710) and not for locks, so a writer that holds the lock of a key and has its timestamp already
is invisible to it. The validator's own timestamp comes after that (718), above the writer's.

### Reproduction

`repro/tests/test_bug3_stale_read_commits.rs`: the first test holds the oracle's answer back on its
way to U, as a network would (the first window); the second runs U while T's request for a
timestamp is on its way (the second window), on one thread; the third uses the crate's own oracle
and storage, three threads started together for ten seconds, a writer of 64 keys, and nothing held
back.

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug3_stale_read_commits -- --test-threads=1
```

| Method | Reproduced |
|---|---|
| Controlled timing, first window | 20 of 20 runs; on 0.2.6 20 of 20 |
| Controlled timing, second window | 20 of 20 runs; on 0.2.6 20 of 20 |
| Public API | 20 of 20 runs; on 0.2.6 20 of 20 (1,143 of 358,029 rounds, at least 3 in each run; on 0.2.6 9,096 of 588,892, at least 44) |

Observed:

```
no order of the three transactions explains what they answered: Serial { t: Some(5), t_saw_u:
  false, r_saw_u: true, r_saw_t: false }
no order of the three transactions explains what they answered: Serial { t: Some(5), t_saw_u:
  false, r_saw_u: true, r_saw_t: false }
D-3 under load: 63 of 22932 rounds have no serial order
```

Expected: T's commit answers `SerializationFailure`, as it does when U's record is written a moment
earlier.

Control (`control_3_*`): the same three with U Serializable; T is refused: passed in 20 of 20 runs, on both trees.

In the model: `MC_hunt_mixed` finds a cycle (`SerialOrder`), 54 steps; `MC_ser`, the same
programs with every transaction Serializable, has none. The property is the one of Adya, Liskov and
O'Neil for mixed levels: a weaker transaction's own reads do not count, its writes do. The recorded
run `traces/late-1.json` breaks it too.

### Suggested fix

In a Serializable commit, take the `commit_ts` before the validation, and refuse a read key that
another transaction holds locked as well as one with a newer record, looking at the lock before the
record. In the model this restores the serial order with writers at any level (`MC_fixed_mixed`), and
does so without `ssi_commit_lock` (`MC_fixed_ser`): the mutex would not be needed any more. The
price is a refusal for a reader of a key that is locked by a transaction that then fails, and two
transactions that read what the other writes can both be refused; the planned commit without the
mutex is this fix with a rule for who waits (`without-the-mutexes.md`). Not tested in code. The
alternative is to document that Serializable holds only among Serializable transactions.

### Supporting evidence

- Developer intent: the level is documented as "SI + detection of serialization anomalies (write
  skew prevention)" with no word on the others' levels, and the crate's own tests expect the writes
  of default-level transactions to be detected: `tests/isolation_levels.rs:457-478` and `:511-531`,
  `tests/model_findings.rs:56-81`.
- Level: 0 for the third test; the first two control only when a public trait's answer arrives.

---

## Entry 4: With external apply, a collection at gc_watermark() removes the version a pinned reader needs

- **Finding ID**: D-4
- **Source**: MC (`spec/MC_hunt_horizon.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/percolator.rs:393-398`, `:347-382`

### Impact

In external-apply mode a reader that `safe_read_ts` pinned to an older snapshot finds that snapshot
collected: a key that has a value there reads as "no value". The reader is a registered transaction
the whole time and does what the documents say. An embedder that collects its own store at the same
watermark loses the version there as well.

### Trigger scenario

1. A key has a version `v1`, committed and applied.
2. A writer registers in flight, writes `v2` and commits. `commit()` has returned; the embedder has
   not applied it yet, so it has not called `mark_txn_applied`.
3. A reader begins and calls `safe_read_ts`: the writer stays in flight for all 40 looks, and the
   answer is one below the writer's `start_ts`, where `v1` is the key's version.
4. The collector calls `gc_watermark()` and collects at its answer.
5. `v1` is gone; the reader finds nothing at its horizon.

How typical: every collection that runs while a commit is being applied and a reader is pinned
below it, which is the case `safe_read_ts` is for. A slow apply makes it likely.

### Root cause

`gc_watermark` is the least `start_ts` in the active registry (393-398). The writer left that
registry when `commit()` returned (665), and the reader is in it under its own `start_ts`, which is
above the horizon it was given. Nothing tells the registry about the horizon.

### Reproduction

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug4_horizon_collected
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs; on 0.2.6 20 of 20 |

Observed:

```
assertion `left == right` failed: the reader is registered at 5 and pinned to 2; a collection at
  the watermark 5 removed 2 entries and its version with them
  left: None
 right: Some("v1")
```

Expected: the watermark stays at or below the horizon of a registered reader.

Control (`control_4_*`): the same collection while the writer has not committed yet; its
`start_ts` still bounds the watermark and the version stays: passed in 20 of 20 runs, on both trees.

In the model: `MC_hunt_horizon` (`HorizonKept`), 62 steps; the recorded run
`traces/pinned-1.json` breaks it too.

### Suggested fix

Not a small one, and a decision for the maintainers. Keeping the writer in the active registry
until it is marked is not enough by itself: a watermark taken before the reader is pinned can still
be above its horizon. A sketch that closes it: writers stay registered until marked; the reader
registers its horizon, then checks a published floor of the collector and asks again when the floor
is above it; the collector publishes its watermark as that floor, walks the registry once more, and
collects at the lower of the two. The sketch was reasoned about and neither modeled nor tested. The
alternative is to document that in external-apply mode a collection has to stay below the horizon of
every reader the embedder has.

### Supporting evidence

- Developer intent: `gc_watermark`, "no active transaction reads below it, nor any that begins
  after"; `safe_read_ts`, "returning a consistent snapshot just before it".
- Level: 0.

---

## Entry 5: A commit with nothing buffered keeps the transaction in the in-flight registry

- **Finding ID**: D-5
- **Source**: MC (`spec/MC_hunt_empty_commit.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/percolator.rs:670-672`

### Impact

In standalone mode one transaction that was registered in flight and then wrote nothing pins every
later reader below its `start_ts`, for as long as the store lives. Each `safe_read_ts` first waits
through its 40 looks and then answers a snapshot that never gets newer.

### Trigger scenario

1. A program registers a transaction with `inflight_writes().register(..)` at its first intent to
   write.
2. The write turns out to be empty (no row matched, say) and the transaction buffers nothing.
3. It commits, and `commit()` answers `Ok`.

How typical: only programs that use the in-flight registry, which is meant for external apply.
There the embedder calls `mark_txn_applied` after every commit that succeeded, which removes the
entry; without external apply the document says that `commit` does it.

### Root cause

`commit_registered` returns at 670-672 when nothing is buffered, before the lines that unregister
the writer (733-735). A commit that wrote something, a failed commit and a drop all unregister it.

### Reproduction

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug5_empty_commit_stays_in_flight
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs; on 0.2.6 20 of 20 |

Observed:

```
the transaction has ended, 1 is registered, and readers are pinned (now, horizon): [(4, 0), (7,
  0), (10, 0)]
```

Expected: the registry is empty after the commit, and a reader's horizon is the time it asked for.

Control (`control_5_*`): the same transaction with one write: passed in 20 of 20 runs, on both trees.

In the model: `MC_hunt_empty_commit` (`NoOrphanInflight`), 12 steps; the recorded run
`traces/levels-1.json` breaks it too.

### Suggested fix

Unregister in the early return as well, when external apply is off. In the model:
`MC_fixed_empty_commit`. Not tested in code.

### Supporting evidence

- Developer intent: the field's document (221-224), "kovan unregisters it when its effects are
  durably visible (at `commit` standalone, or via `mark_txn_applied` in external-apply mode)"; the
  registry's (107-109), "`commit`/`rollback` still unregister defensively";
  `tests/safe_read_watermark.rs`, "commit_failure_unregisters_defensively".
- Level: 0.

---

## Entry 6: Locking again a key the transaction holds can overwrite another transaction's lock

- **Finding ID**: D-6
- **Source**: MC (`spec/MC_hunt_relock.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/lock_table.rs:51-67`; the same code at `kovan-mvcc/src/storage.rs:120-136`

### Impact

`LockTable::try_lock` and `InMemoryStorage::put_lock` answer `Ok` to two transactions for one key.
The second one's lock is gone: it believes that it holds the key and finds the other's lock there.
Two writers inside one lock is what a lock table is there to prevent.

### Trigger scenario

1. Transaction 1 holds a key and locks it again (to change what the lock says, or on a retry).
2. Between the two steps of that call another thread releases the lock (a lease that ran out, a
   resolver) and transaction 2 locks the key and is answered `Ok`.
3. Transaction 1's second step writes its lock over transaction 2's and is answered `Ok`.

How typical: not from this crate's transactions, whose keys are distinct and which lock each once.
It takes a program that uses `LockTable` or `Storage` directly, serves one transaction from several
threads or releases locks from outside, and locks a key again.

### Root cause

`insert_if_absent` answers the caller's own lock, and `insert` then writes without a look at what
is there by then (`lock_table.rs:52-57`):

```rust
match self.locks.insert_if_absent(key.to_vec(), lock_info.clone()) {
    None => Ok(()), // Acquired
    Some(existing) => {
        if existing.txn_id == lock_info.txn_id {
            // We own it. Overwrite to update info if needed.
            self.locks.insert(key.to_vec(), lock_info);
```

### Reproduction

`repro/tests/test_bug6_relock_overwrites.rs`: two threads started together, round after round for
five seconds, one test for each of the two types.

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug6_relock_overwrites -- --test-threads=1
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs of each of the two tests; on 0.2.6 20 of 20 |

Observed:

```
D-6 LockTable: 340311 of 3520000 rounds overwrote a lock
D-6 InMemoryStorage: 349141 of 3330000 rounds overwrote a lock
```

Expected: the second step happens only if the lock is still the caller's; else the call answers
`LockConflict`.

Control (`control_6_*`): the same calls one after the other; transaction 1's second try is refused:
passed in 20 of 20 runs, on both trees.

In the model: `MC_hunt_relock` (`OneHolder`), 5 steps; `MC_locktable`, in which no transaction
locks a key it holds, has no violation. The recorded run `traces/locks-1.json` breaks it too.

### Suggested fix

Make the second step conditional on the holder: `HopscotchMap::replace_if` with the transaction's
ID, and when it answers that the lock is no longer the caller's, claim again. In the model:
`MC_fixed_relock`. Not tested in code.

### Supporting evidence

- Developer intent: "Returns Ok(()) if successful, Err if key is already locked" (`lock_table.rs`).
- Level: 0.

---

## Entry 7: Rollback records above a key's latest commit are never collected

- **Finding ID**: D-7
- **Source**: Code Review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/storage.rs:215-227`; `kovan-mvcc/src/percolator.rs:890-894`

### Impact

Every Serializable commit that is refused at validation leaves a record on each key it wanted to
write. As long as the key is not committed by someone, no collection removes them, at any
watermark: memory grows with the number of refused commits, and every read of the key walks all of
them under the key's mutex.

### Trigger scenario

1. Serializable transactions read a key that changes often and write another one.
2. Their commits are refused (`SerializationFailure`); each leaves a Rollback record on the key it
   wrote.
3. The program collects at `gc_watermark()` as the document says; nothing is removed.

How typical: a contended Serializable workload in which the written key is seldom committed, or
never. One commit of the key lets the records below it go at the next collection.

### Root cause

`gc_writes` keeps everything at or above the latest commit at or below the watermark, and removes
nothing when there is none (`storage.rs:220-226`). A Rollback record above that commit is below the
watermark and is no version. `rollback` writes one for each key it held (`percolator.rs:889-894`),
"to prevent resurrection of this start_ts", which cannot happen in this crate: `commit` consumes the
`Txn`. `get_latest_commit` passes them one by one (`storage.rs:170-182`).

### Reproduction

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug7_rollback_records_stay -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs; on 0.2.6 20 of 20 |

Observed:

```
D-7: 0 refused commits: 0 records removed, 0 bytes held, a read of the key takes 907ns
D-7: 1000 refused commits: 0 records removed, 49520 bytes held, a read of the key takes 1.885µs
D-7: 10000 refused commits: 0 records removed, 489784 bytes held, a read of the key takes 23.327µs
D-7: 100000 refused commits: 0 records removed, 4895416 bytes held, a read of the key takes
  934.829µs
```

Expected: `gc_writes` removes them: "Remove write records with commit_ts < watermark, keeping the
latest visible version."

Control (`control_7_*`): the same thousand refused commits and then one commit of the key; the same
collection removes all thousand: passed in 20 of 20 runs, on both trees.

Not in the model: it is about memory, not about an order of steps.

### Suggested fix

Collect the Rollback records at or below the watermark wherever they stand: no active transaction
has a `start_ts` that could meet them. Or write none at all, since nothing in the crate needs them;
that also ends the extra refusals they cause (`MvccError::RollbackRecord` for an older writer of the
key, 786-792). Not tested.

### Supporting evidence

- Developer intent: the trait's document, quoted above; `storage.rs:220-222`, "a Rollback record is
  no version and keeps nothing".
- Level: 0.

---

## Entry 8: A transaction min_active_ts_bounded leaves out reads "no value" instead of an error

- **Finding ID**: D-8
- **Source**: MC (`spec/MC_hunt_max_age.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/percolator.rs:62-77`, `:589-629`

### Impact

`min_active_ts_bounded` is there so that one long transaction does not hold collection back. That
transaction is not told: once a collection used the bound, `read` answers `Ok(None)` for a key that
has a value in its snapshot, also for one it has read before. A long report silently misses rows.

### Trigger scenario

1. A RepeatableRead transaction reads a key and stays open.
2. The key is committed twice more; the transaction is now older than `max_age` timestamps.
3. The program collects at `min_active_ts_bounded(now, max_age)`, the use its document describes
   ("prevents long-running OLAP queries from blocking GC").
4. The transaction reads the key again and is answered `Ok(None)`.

How typical: every use of the function while an old transaction still reads; that is the case it is
for. Nothing in the crate calls it.

### Root cause

The bound leaves the old transaction out (67), so its version is collected. `read` finds no record
at or below its timestamp and answers `None` (629): it cannot tell "never written" from "collected",
since no one tells it how far collection has gone.

### Reproduction

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug8_aged_reader_reads_none
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs; on 0.2.6 20 of 20 |

Observed:

```
the snapshot read Some("v1") and now reads Ok(None)
```

Expected: the old value, or an error that says that the snapshot is too old.

Control (`control_8_*`): the same steps with `gc_watermark()`; the old snapshot stays: passed in 20 of 20 runs, on both trees.

In the model: `MC_hunt_max_age` (`SnapshotRead`), 44 steps; the recorded run
`traces/aged-1.json` breaks it too.

### Suggested fix

A floor in the instance that a collection raises before it removes anything, and that `read` checks
after it has looked: a transaction whose timestamp is below it is answered an error ("snapshot too
old") instead of a value. Or, at least, a warning in the document of `min_active_ts_bounded`. Not
tested.

### Supporting evidence

- Developer intent: `read`'s document, "the key's value in the snapshot, or `None` when it holds
  none there", and "never a guess".
- Level: 0.

---

## Entry 9: A key once written is never forgotten

- **Finding ID**: D-9
- **Source**: Code Review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/storage.rs:142-155`, `:184-197`, `:215-245`

### Impact

A key that was written, deleted and collected still costs 844 bytes: its Delete record,
its entries in two maps, and a mutexed map behind each. A store of keys that come and go (sessions,
job IDs, a queue) grows with the number of keys ever used, not with those in use, and
`scan_write_keys` answers all of them.

### Trigger scenario

1. A key is written, later deleted, and never used again.
2. The program collects it at `gc_watermark()`, with no transaction open.
3. The key's entries stay, for each such key.

How typical: any workload whose keys are not a fixed set, over a long time.

### Root cause

`gc_writes` keeps the latest commit at or below the watermark whatever its kind
(`storage.rs:223-226`), and nothing removes an entry of `writes` or `data` once it is there: the two
`insert_if_absent` calls (`storage.rs:147`, `:189`) have no counterpart.

### Reproduction

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug9_deleted_keys_stay -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs; on 0.2.6 20 of 20 |

Observed:

```
D-9: bytes held after 25000, 50000, 75000 and 100000 keys written, deleted and collected:
  [21140176, 42237360, 61237360, 84431664], 844 a key
assertion `left == right` failed: every key was deleted and collected, 100000 remain
```

Expected: a key whose latest version is a Delete below the watermark has no version anyone can read,
and goes.

Control (`control_9_*`): as many writes and deletes of 100 keys used again and again; what they hold
does not grow: passed in 20 of 20 runs, on both trees.

Not in the model: it is about memory.

### Suggested fix

When a collection finds that a key's latest record is a Delete below the watermark and nobody holds
its lock, remove its records, its data and both map entries. That needs care: a `put_write` that
loaded the entry before it was removed would write to a map nobody can find any more, so the entry
has to be marked dead under its mutex and a writer that meets the mark has to look again. Or document
that the memory of a key is kept for good. Not tested.

### Supporting evidence

- Developer intent: the trait's document says "keeping the latest visible version", which covers the
  record of a live key; that a deleted key keeps everything is said nowhere.
- Level: 0.

---

## Entry 10: Three sentences of the documents say what the code does not do

- **Finding ID**: D-10
- **Source**: Code Review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/percolator.rs:325-329`, `:333-335`; `kovan-mvcc/src/lib.rs:15`

### Impact

A reader who relies on them is misled; nothing goes wrong by itself.

1. `mark_txn_applied`: "No-op unless `external_apply`." It removes the registration in either mode.
2. `safe_read_ts`: "returns `oracle_now` after a single wait-free `is_empty` check". It makes no
   such check; the comment inside the function (348-355) says why not.
3. The crate's document: "The system uses a `LockTable` to manage active transactions". Nothing in
   the crate uses it; locks are in the `Storage`, active transactions in a registry.

### Trigger scenario

Reading the documents.

### Root cause

The first two came with the code they contradict, in one commit (pull request #19). The third is as old
as the crate, in which only `lock_table.rs` itself uses the type.

### Reproduction

The first sentence, by a test; the other two by reading the lines named.

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug10_documents
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs; on 0.2.6 20 of 20 |

Observed:

```
external apply is off and the call removed the registration
```

Expected: the document or the code changes, so that they agree.

### Suggested fix

Correct the three sentences. For the first, the behavior is the useful one (calling it is harmless
in either mode); the sentence should say that it removes the registration.

### Supporting evidence

- Level: 0 for the first sentence.

---

## Entry 11: A transaction that ends on a thread without a kovan thread ID ends the process, or stays registered for good

- **Finding ID**: D-11
- **Source**: Code Review (found while entry 1 was being reproduced)
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-mvcc/src/percolator.rs:900-908`, `:477`, `:482`;
  `kovan-map/src/hopscotch.rs:553-558`

### Impact

When kovan has no thread ID left, everything that uses it on a thread without one panics
("exceeded maximum thread count (65536)"), and a caller can catch that; `begin()` behaves so. A
transaction that ends on such a thread does not: with a buffered write, or at the Serializable
level, its `commit()` or its drop aborts the process. A transaction with neither panics once and is
caught, but its registration stays, and `gc_watermark()` never passes its `start_ts` again.

### Trigger scenario

1. A transaction is begun on one thread and moved to another (`Txn` is `Send`).
2. All 65,536 thread IDs of kovan are in use, and the second thread has none: it never used kovan.
3. The second thread commits the transaction or drops it.

How typical: rare. It needs 65,536 threads that have used kovan, alive at once, or IDs that threads
kept (`kovan::Guard`'s document names such a case). The point is the difference: a process that
survives this state in every other call does not survive it here.

### Root cause

The first map operation of `commit()` or of `rollback()` (from `Drop`) pins, and the pin panics. The
stack unwinds and drops the transaction's own maps, `writes` (477) and `read_set` (482). The drop
of a `HopscotchMap` pins as well (`hopscotch.rs:557`), so it panics while the stack is already
unwinding, and Rust aborts. Without such a map the unwinding ends, and nothing unregisters the
transaction (`commit` turned `Drop` off, as in entry 1; a `Drop` that panicked does not run again).

### Reproduction

The scenario runs in a process of its own, which the test starts. The IDs are handed out by threads
that end one after another and keep their ID, each with a guard it forgets in a thread-local
destructor (the case `kovan::Guard` documents), so the process has few threads at any time.

```
cd autospec/kovan-mvcc/repro && cargo test --release --no-fail-fast --test test_bug11_ends_without_a_thread_id
```

| Method | Reproduced |
|---|---|
| Public API | 20 of 20 runs of each of the three tests; on 0.2.6 20 of 20 |

Observed:

```
the process ended with signal: 6 (SIGABRT) (core dumped)
  thread '<unnamed>' (3196563) panicked at kovan/src/slot.rs:809:13:
  kovan: exceeded maximum thread count (65536)
  thread '<unnamed>' (3196563) panicked at kovan/src/slot.rs:809:13:
  kovan: exceeded maximum thread count (65536)
  thread '<unnamed>' (3196563) panicked at library/core/src/panicking.rs:233:5:
  panic in a destructor during cleanup
  thread caused non-unwinding panic. aborting.
the process ended with signal: 6 (SIGABRT) (core dumped)
  thread '<unnamed>' (3381862) panicked at kovan/src/slot.rs:809:13:
  kovan: exceeded maximum thread count (65536)
  thread '<unnamed>' (3381862) panicked at kovan/src/slot.rs:809:13:
  kovan: exceeded maximum thread count (65536)
  thread '<unnamed>' (3381862) panicked at library/core/src/panicking.rs:233:5:
  panic in a destructor during cleanup
  thread caused non-unwinding panic. aborting.
no transaction is open, and no watermark passes the one that ended
  thread '<unnamed>' (3610187) panicked at kovan/src/slot.rs:809:13:
  kovan: exceeded maximum thread count (65536)
  child: the call returned: false, registered: 1
```

Expected: the panic of the pin reaches the caller, as from `begin()`, and the transaction is
unregistered.

Control (`control_11_*`): the same commit with one ID left for the second thread: passed in 20 of 20 runs, on both trees.

Not in the model: it has neither thread IDs nor a process that ends.

### Suggested fix

The general cause is the audit's F-8 ("nine destructors call `pin`"), of which this crate meets the
map's. Two parts. In `kovan-map`: the drop of a `HopscotchMap` has the map to itself and needs no guard to
read its table pointer, so it can load it without a pin (its `flush_pending` already does nothing
on a thread that retired nothing). That ends the abort: the first panic reaches the caller. In this
crate: `Drop` and `commit` still pin to unregister; a registration the transaction owns (an entry
it holds, marked ended by a store) would need no map operation. Not tested. The decision for pull
request #54 that only `pin` panics when no ID is left does not change this finding, since the drop
of a map calls `pin`.

### Supporting evidence

- Developer intent: the claim of a thread ID is written so that its panic can be caught
  (`kovan/src/slot.rs:804-805`); the limit is documented (`kovan/src/lib.rs:15`).
- Backtrace of the second panic: `alloc_tid`, `Handle::protect_load_cold`, the drop of
  `HopscotchMap`, the drop of `Txn`, `Txn::commit`.
- Level: 0.
