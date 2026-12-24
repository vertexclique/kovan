# Bug Report - kovan-mvcc

What the model checker found, before the code was asked. What the code answers, with run counts,
is in `../confirmed-bugs.md`, which also has the four findings that are not from the model (D-7,
D-9, D-10, D-11).

## Summary

- Scenarios tested: 6 of 6 (`brief-coverage.md`)
- Bugs found: 7
- Configurations run: 99 (`RESULTS.txt`): 28 that are expected to hold, 9 hunts, 32
  with a planted defect, 3 of random walks, 26 on the commit planned without the mutex, and
  `MC_live_premise`, which shows that the liveness configurations are about transactions that end

A counterexample is `counterexamples/<configuration>.txt`, one line a step: who moved, from which
program counter to which, and what changed. The program counters are named in `base.tla`.

## Bug 1: A panic inside commit() leaves the transaction's locks, data and registrations for good

- **Finding**: D-1
- **Scenario**: 3, a transaction that stops or unwinds
- **Invariant violated**: `NoOrphanLock` (also `NoOrphanData`, `NoOrphanActive`, `NoOrphanInflight`)
- **Config**: `MC_hunt_panic_commit.cfg`; for a transaction dropped without a commit
  `MC_hunt_panic_drop.cfg`, `NoOrphanActive`
- **Counterexample**: `counterexamples/MC_hunt_panic_commit.txt`, 15 steps

### Trace Summary

1. A transaction of one key takes the key's lock, finds no newer record and writes its value.
2. The call for its commit timestamp panics.
3. The transaction is over and the key is still locked.

### Root Cause

`commit` sets `committed` before its first step, so the drop that follows the panic cleans nothing
up, and nothing else in the crate removes a lock that is not its own. `Drop` itself removes the
registration only after `rollback` has returned, so a panic in that rollback leaves it.

### Affected Code

- `kovan-mvcc/src/percolator.rs:661`, `:900-908`

### Recommendation

Before the commit point `Drop` rolls back, after it `Drop` writes the records that are left and
removes the locks; the registrations go in every case, by a guard. Which of the two it is, `Drop`
has to see from the primary's record, not from a flag (`MC_seeded_undo_by_flag`). `rollback` has to
give a key's lock back last for that: with today's order a panic between the lock (886) and the
value (887) leaves the value (`MC_seeded_undo_lock_first`). With both, `MC_fixed_panic` and
`MC_fixed_panic_drop` hold. The other candidates are in `../confirmed-bugs.md`.

## Bug 2: A panic of the oracle inside begin() leaves a registration nobody owns

- **Finding**: D-2
- **Scenario**: 3
- **Invariant violated**: `NoOrphanActive`
- **Config**: `MC_hunt_panic_begin.cfg`
- **Counterexample**: `counterexamples/MC_hunt_panic_begin.txt`, 3 steps

### Trace Summary

1. `begin` registers the transaction under a bound.
2. The call for its start timestamp panics.
3. No `Txn` was made, so nobody unregisters it.

### Root Cause

The registration has to come before the timestamp, and its owner, the `Txn`, is built after it.

### Affected Code

- `kovan-mvcc/src/percolator.rs:424-427`

### Recommendation

A guard around the first registration (`MC_fixed_panic` holds).

## Bug 3: A Serializable commit misses a weaker-level commit whose record comes after its validation

- **Finding**: D-3
- **Scenario**: 2, Serializable validation
- **Invariant violated**: `SerialOrder`
- **Config**: `MC_hunt_mixed.cfg`
- **Counterexample**: `counterexamples/MC_hunt_mixed.txt`, 54 steps

### Trace Summary

1. b1, Serializable, reads key 1. a1, ReadCommitted, locks key 1 and takes `commit_ts` 3.
2. c1, Serializable, begins at 4.
3. b1 writes key 2, takes the mutex, finds no new record of key 1, takes `commit_ts` 5.
4. a1's record is written, at 3. c1 reads key 1 with a1's value and key 2 without b1's.
5. b1 before a1 (it read key 1 without it), a1 before c1, c1 before b1: a cycle.

### Root Cause

The validation looks for records and not for locks, and only Serializable commits take the mutex.
The commit timestamp comes after the validation, so a whole commit fits between the two as well.

### Affected Code

- `kovan-mvcc/src/percolator.rs:688-710`, `:718`

### Recommendation

`commit_ts` first, then for each key read its lock, then its records (`MC_fixed_mixed`,
`MC_next_mixed` hold). Then the mutex is not needed (`MC_fixed_ser`, `MC_next_ser` hold).

## Bug 4: With external apply, a collection at gc_watermark() removes the version a pinned reader needs

- **Finding**: D-4
- **Scenario**: 4 and 5, garbage collection and external apply
- **Invariant violated**: `HorizonKept`
- **Config**: `MC_hunt_horizon.cfg`
- **Counterexample**: `counterexamples/MC_hunt_horizon.txt`, 62 steps

### Trace Summary

1. a1 commits key 1 at 2 and is applied. a2 is in flight since 3, and commits key 1 at 4.
2. b1 begins at 5 and asks for its horizon: a2 is not applied, so the answer will be 2.
3. A collection takes its watermark, 5, the start of the oldest open transaction, and removes the
   version at 2.
4. b1 is answered 2, where key 1 has nothing any more.

### Root Cause

`gc_watermark` knows the active transactions' start timestamps and not the horizons that were given
out, which can be older.

### Affected Code

- `kovan-mvcc/src/percolator.rs:393-398`, `:347-382`

### Recommendation

The watermark has to take the in-flight registry's bound into account, and a horizon has to stay
registered as long as its reader. No small change was found to be right; see `../confirmed-bugs.md`.

## Bug 5: A commit with nothing buffered keeps the transaction in the in-flight registry

- **Finding**: D-5
- **Scenario**: 5
- **Invariant violated**: `NoOrphanInflight`
- **Config**: `MC_hunt_empty_commit.cfg`
- **Counterexample**: `counterexamples/MC_hunt_empty_commit.txt`, 12 steps

### Trace Summary

1. A transaction is registered in flight, reads, and commits without a write.
2. It is over, and its registration is still there.

### Root Cause

`commit_registered` returns before it reaches the lines that unregister.

### Affected Code

- `kovan-mvcc/src/percolator.rs:670-672`

### Recommendation

Unregister there too when external apply is off (`MC_fixed_empty_commit` holds).

## Bug 6: Locking again a key the transaction holds can overwrite another transaction's lock

- **Finding**: D-6
- **Scenario**: 6, the lock table
- **Invariant violated**: `OneHolder`
- **Config**: `MC_hunt_relock.cfg` (module `MC_locktable`)
- **Counterexample**: `counterexamples/MC_hunt_relock.txt`, 5 steps

### Trace Summary

1. q1 holds the key and locks it again: the claim fails, the lock it finds is its own.
2. q1's lock is released, and p1 takes the key.
3. q1's second step inserts, unconditionally: both were answered `Ok`.

### Root Cause

The renewal of an own lock is a look and then an unconditional insert.

### Affected Code

- `kovan-mvcc/src/lock_table.rs:51-67`, `kovan-mvcc/src/storage.rs:120-136`

### Recommendation

The second step only if the lock is still the caller's, else claim again (`MC_fixed_relock` holds).

## Bug 7: A transaction min_active_ts_bounded leaves out reads "no value" instead of an error

- **Finding**: D-8
- **Scenario**: 4
- **Invariant violated**: `SnapshotRead`
- **Config**: `MC_hunt_max_age.cfg`
- **Counterexample**: `counterexamples/MC_hunt_max_age.txt`, 44 steps

### Trace Summary

1. a1 commits key 1 at 2. b1 begins at 4 and reads key 1; a2 commits it again at 5.
2. A collection at the bounded watermark, which leaves b1 out, removes the version at 2.
3. b1's read answers "no value".

### Root Cause

A read cannot tell "never written" from "collected".

### Affected Code

- `kovan-mvcc/src/percolator.rs:62-77`, `:589-629`

### Recommendation

A floor a collection raises and a read checks. Not modeled.

## Not a finding of the crate

The crate has nothing that resolves the locks a dead transaction left. Two configurations are
warnings to whoever writes such a resolver over the public `Storage`; both violate
`HalfCommitLocked`:

- `MC_hunt_resolver_live`: the holder may still be running. `commit_primary` looks at its lock (818)
  and writes its record (839) in two calls, and a resolver that rolls it back between them leaves
  half of a commit.
- `MC_seeded_resolver_by_lock`: the primary's lock does not decide. The record (839) and the removal
  of that lock (842) are two calls as well, so a transaction that stopped between them is committed
  and its primary is still locked. Percolator makes the two changes in one step and can go by the
  lock; here a resolver has to look for the record and go by that. The one that does is right for
  every step a holder can stop at (`MC_resolver`).

## Not Reproduced

Scenarios whose searches found nothing. "Complete" means every state within the bounds.

| Scenario | Config | States Explored | Result |
|---|---|---|---|
| 1. Commits below Serializable | `MC` | 3,104,340 | complete, no violation |
| 1. Commits below Serializable | `MC_rivals` | 360,425 | complete, no violation |
| 1. Commits below Serializable | `MC_any` | 2,411,581 | complete, no violation |
| 1. Commits below Serializable | `MC_steps` | 4,679,928 | complete, no violation |
| 1. Every transaction ends | `MC_live` | 33,535 | complete, no violation |
| 1. Every transaction ends | `MC_live_mutex` | 39,614 | complete, no violation |
| 2. All Serializable | `MC_ser` | 1,644,305 | complete, no violation |
| 2. All Serializable | `MC_one_commits` | 326,295 | complete, no violation |
| 3. A panic, seen by the others | `MC_fault` | 1,093,198 | complete, no violation |
| 3. The locks of a dead holder, resolved by another | `MC_resolver` | 2,040,352 | complete, no violation |
| 4. Collections | `MC_gc` | 7,185,519 | complete, no violation |
| 4. Collections | `MC_gc_rewrite` | 2,662,035 | complete, no violation |
| 4. Collections | `MC_gc_fresh` | 4,556,728 | complete, no violation |
| 4. Collections | `MC_gc_keys` | 8,604,123 | complete, no violation |
| 4. Collections | `MC_max_age_ser` | 5,343,252 | complete, no violation |
| 4. Collections | `MC_steps_gc` | 54,746 | complete, no violation |
| 5. External apply and the horizon | `MC_external` | 1,616,690 | complete, no violation |
| 5. External apply and the horizon | `MC_standalone` | 1,130,986 | complete, no violation |
| 5. External apply and the horizon | `MC_no_epoch` | 960,752 | complete, no violation |
| 5. External apply and the horizon | `MC_steps_external` | 9,648 | complete, no violation |
| 6. The lock table, each key locked once | `MC_locktable` | 592 | complete, no violation |
| 1, 2, 4. Random walks | `MC_sim` | 4,415,413 | random walks, no violation |
| 5. Random walks | `MC_sim_external` | 3,050,438 | random walks, no violation |
| 3. Random walks | `MC_sim_fault` | 4,147,292 | random walks, no violation |
