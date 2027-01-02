# Specular check of kovan-mvcc

Revision checked: `db65b61` (pull requests #53 and #54, kovan 0.2.7) against kovan 0.2.6
(`7355dc8`); `kovan-mvcc/src` and `kovan-map/src` are the same in both. Tool: Specular 1.7.1
(checkout `9544db0b`), TLC 2026.11.26 (rev 1138302). Crate: `kovan-mvcc`. Done on 2026-12-23
and 24.

## State in pull request #54

| Entry | State | Where |
|---|---|---|
| D-1 | fixed: a commit that unwinds gives back what it took, or goes on to its end once its primary is committed | `kovan-mvcc/tests/commit_panics.rs`, `proofs/tla/mvcc` (`MV_panic`, `MV_panic_skew`) |
| D-2 | fixed: a `begin` whose oracle panics leaves no entry | `kovan-mvcc/tests/commit_panics.rs` (`a_begin_whose_oracle_panics_leaves_no_entry`) |
| D-3 | fixed: a validation looks at the lock of every key it read, and at its holder's `commit_ts` | `kovan-mvcc/tests/commit_order.rs`, `shuttle_commit.rs`, `proofs/tla/mvcc` (`SerialReads`) |
| D-5 | fixed: every end of a commit ends its writer's registration | `kovan-mvcc/tests/commit_order.rs` (`a_commit_ends_its_writer`) |
| D-7 | fixed: a refused commit writes no Rollback record | `kovan-mvcc/tests/commit_order.rs` (`a_refused_commit_leaves_nothing`) |
| D-6 | fixed: a second lock of a key by its holder writes over its own lock only | `kovan-mvcc/tests/shuttle_lock_table.rs` (`shuttle_a_second_lock_overwrites_no_other_*`), `proofs/tla/mvcc` (`Locks.tla`, `LK_mut_relock_overwrites`) |
| D-10 | fixed: the sentences of `mark_txn_applied` and `safe_read_ts` say what the code does; the third went with the crate's text on its locks | `repro/tests/test_bug10_documents.rs` |
| D-11 | fixed: an end that cannot take its entry out marks the transaction as ended; no watermark waits for it, and the registry's next walk takes the entry out. The process no longer ends there since the map's drop needs no thread ID | `kovan-mvcc/tests/no_id.rs`, `proofs/tla/mvcc` (`Ended.tla`, `EN_mut_ended_stays`) |
| D-8 | fixed: a read that finds no commit under a collection's cut answers an error, which says that its versions were collected. Each key's chain keeps the greatest `commit_ts` a collection kept with records under it; the read looks at it after its walk | `kovan-mvcc/tests/collected_snapshot.rs`, `tests/version_store.rs`, `tests/shuttle_read_at.rs`, `proofs/tla/mvcc` (`VS_mut_none_without_floor`, `MV_mut_read_ignores_floor`) |
| D-4 | fixed: a transaction asks `Txn::safe_read_ts` and holds its answer until it ends. Once a writer was registered in flight, `gc_watermark` is also at or below the `start_ts` of every writer in flight and every answer held: a walk of the writers and a second walk of the active registry | `kovan-mvcc/tests/held_horizon.rs`, `tests/shuttle_horizon.rs`, `src/percolator/horizon_tests.rs`, `proofs/tla/mvcc` (`PinnedRead`, `MV_pin*`, `MV_mut_pin_*`, `MV_mut_gc_*`), `repro/tests/test_bug4_horizon_collected.rs` |
| D-9 | open | - |

The crate's two kinds of mutex are gone: the version store and the commit take no lock.
`without-the-mutexes.md` was the input of that change. The model in `spec/` is of the revision
checked; the model of the code as it is now is `proofs/tla/mvcc`.

Four reproductions were written against the order of steps of the revision checked and say
now what the fixed commit does: a control no longer asks that the later transaction took its
timestamp second, the control of D-7 and its test expect no Rollback record, and the drop of
D-1 on a failing device expects that nothing is asked of the device. The tests of the open
entries fail at the head as they did.

The reproductions under `repro/` and the scripts beside them are the record of the confirmation
at the revision checked. At the head of this pull request an entry marked fixed no longer
reproduces: the test named in its row holds the code to the fix. Where a script builds kovan
without `std` through `default-features = false`, that was the way at the revision checked; the
std-free build is now the `no-std` feature (`default-features = false, features = ["no-std"]`).

## Result

**Snapshot isolation holds, and Serializable holds when every transaction runs at that level.** Within
the bounds searched there is no dirty read, no read off its snapshot, no lost update, no half of a
commit in a read, no lock of a transaction lost or held by two, no timestamp given twice, and no
version collected that a reader the watermark knows of still needs.

**Eleven defects**, all reproduced through the public API, all present in 0.2.6. Two break what a
transaction promises: a Serializable transaction can commit over a stale read when a writer runs at a
weaker level (D-3), and a panic of the program's own oracle or storage inside `commit()` leaves the keys
locked for good, half of the commit readable and collection stopped (D-1, the audit's F-5). They are
in `confirmed-bugs.md`. None is fixed at the revision checked.

**The two kinds of mutex in the crate are to go.** The commit sketched for that is in the model as
well. Its safety holds and it repairs D-3, with one exception: beside a collection at
`min_active_ts_bounded` its look can miss a commit that is gone. It leaves out the transaction's own
lock, and its claim that one of several rivals always commits is not so. `without-the-mutexes.md`
has this, the changes that repair it in the model, the invariants the new code has to keep, and which
findings sit in the code to be rewritten.

## What was checked

1. **A model of the transactions**, one action for each atomic step of the code
   (`spec/mvcc_txn.tla`, `spec/mvcc_env.tla`): begin, read, write, prewrite key by key, the
   Serializable validation under its mutex, the primary's record, the secondaries, rollback, drop, the
   active and in-flight registries, the walk behind `gc_watermark`, the two halves of a collection,
   external apply and `safe_read_ts`. A transaction can stop at any step, and a call of the oracle or
   the storage can panic. The lock table is a model of its own (`spec/lock_table.tla`).
2. **Exhaustive search** (`spec/RESULTS.txt`), no violation, search complete:

   | Configuration | What | Distinct states | Time |
   |---|---|---|---|
   | `MC` | two writers (read and write back, two keys in both orders, write skew, delete) and a reader of both keys, below Serializable | 3,104,340 | 149 s |
   | `MC_rivals` | three writers of the same keys | 360,425 | 22 s |
   | `MC_any` | every pair of programs of at most two operations on two keys, at any level, committed or dropped | 2,411,581 | 58 s |
   | `MC_ser` | three transactions, all Serializable | 1,644,305 | 68 s |
   | `MC_one_commits` | three Serializable rivals that never give up waiting: one of them commits | 326,295 | 17 s |
   | `MC_steps` | two transactions, no reduction: every step can be preempted | 4,679,928 | 196 s |
   | `MC_steps_gc` | the same beside a collection: a writer, and a reader that reads the key twice | 54,746 | 8 s |
   | `MC_steps_external` | the same with external apply | 9,648 | 5 s |
   | `MC_gc` | a collection beside two writers of a key (put, delete) and a reader of its snapshot | 7,185,519 | 348 s |
   | `MC_gc_rewrite` | a collection of two keys beside any two of the writers of `MC`: read and write back, two keys in both orders, write skew, delete | 2,662,035 | 131 s |
   | `MC_gc_fresh` | a collection beside two writers of a key and a reader at ReadCommitted | 4,556,728 | 261 s |
   | `MC_gc_keys` | a collection of two keys beside two writers of both and a reader of both | 8,604,123 | 447 s |
   | `MC_max_age_ser` | a collection at `min_active_ts_bounded`, nobody gives up waiting: a Serializable writer it leaves out is still refused over a stale read | 5,343,252 | 244 s |
   | `MC_external` | external apply: two writers in flight, a reader that asks for a horizon | 1,616,690 | 97 s |
   | `MC_standalone` | the in-flight registry without external apply | 1,130,986 | 54 s |
   | `MC_no_epoch` | the walk of the in-flight registry without its retry | 960,752 | 45 s |
   | `MC_fault` | a panic at any one call of any transaction: what the others read and commit stays right | 1,093,198 | 52 s |
   | `MC_resolver` | a writer that stops for good at any step, and another that resolves its locks | 2,040,352 | 120 s |
   | `MC_live` | two transactions of any of seven programs: each that began ends | 33,535 | 13 s |
   | `MC_live_mutex` | the same for three Serializable ones, one of which can fail | 39,614 | 22 s |
   | `MC_locktable` | the lock table, three transactions, two keys, each locked once | 592 | 3 s |

   Checked in every state: no timestamp twice (`TsUnique`), no dirty read, every read is the
   latest commit of its snapshot (`SnapshotRead`), first committer wins, no lost update, a serial
   order of the Serializable transactions (`SerialOrder`), the primary's record is the commit
   (`PrimaryDecides`), all or nothing, a key whose record is still to come is locked
   (`HalfCommitLocked`), a lock stays its holder's (`LockHeld`), a record's value is there
   (`DataPresent`), no watermark passes an active transaction, no horizon passes a commit that is not
   applied, nothing is left of a transaction that is over (`NoOrphan`). Each is written out in
   `spec/base.tla`; which configuration enables which: `spec/brief-coverage.md`.
3. **Random walks** over larger bounds, no violation found; they show nothing about what they did
   not visit:

   | Configuration | What | States | Time |
   |---|---|---|---|
   | `MC_sim` | five transactions of three operations on three keys at any level, a collector | 4,415,413 | 241 s |
   | `MC_sim_external` | three writers in flight, two readers at a horizon, the code's own retry bounds | 3,050,438 | 241 s |
   | `MC_sim_fault` | four transactions, two panics, a resolver of the locks left behind | 4,147,292 | 241 s |

4. **The defects in the model.** Seven of the eleven are violations of an invariant, each with its
   counterexample (`spec/counterexamples/`, one line a step):

   | Configuration | Finding | Violates | Distinct states | Time |
   |---|---|---|---|---|
   | `MC_hunt_panic_commit` | D-1 | `NoOrphanLock` | 260 | 5 s |
   | `MC_hunt_panic_drop` | D-1 | `NoOrphanActive` | 132 | 3 s |
   | `MC_hunt_panic_begin` | D-2 | `NoOrphanActive` | 131 | 4 s |
   | `MC_hunt_mixed` | D-3 | `SerialOrder` | 28,300 | 9 s |
   | `MC_hunt_horizon` | D-4 | `HorizonKept` | 348,192 | 33 s |
   | `MC_hunt_empty_commit` | D-5 | `NoOrphanInflight` | 471 | 3 s |
   | `MC_hunt_relock` | D-6 | `OneHolder` | 319 | 4 s |
   | `MC_hunt_max_age` | D-8 | `SnapshotRead` | 2,462,534 | 128 s |
   | `MC_hunt_resolver_live` | - | `HalfCommitLocked` | 8,918 | 6 s |

   `MC_hunt_resolver_live` is no defect of the crate: it shows what a program that resolves the locks
   of a transaction still running would break. The other thing such a program has to know is
   `MC_seeded_resolver_by_lock`: the primary's lock can still be there after the commit, unlike in
   Percolator, so the primary's record decides.
5. **Suggested fixes, in the model only**, on the programs that broke before; no violation, search
   complete:

   | Configuration | Finding | Fix | Distinct states | Time |
   |---|---|---|---|---|
   | `MC_fixed_panic` | D-1, D-2 | `Drop` finishes or rolls back a commit that unwinds, `rollback` gives a key's lock back last; a guard for the registration in `begin` | 3,731,128 | 137 s |
   | `MC_fixed_panic_drop` | D-1, D-2 | the same, with transactions that are dropped without a commit: the registrations go even when the rollback of `Drop` panics | 1,947,476 | 72 s |
   | `MC_fixed_mixed` | D-3 | `commit_ts` first, then each read key's lock and its records; writers at any level | 303,123 | 23 s |
   | `MC_fixed_ser` | D-3 | the same, all Serializable, without the mutex | 3,270,172 | 150 s |
   | `MC_fixed_empty_commit` | D-5 | the early return unregisters as well | 1,248 | 3 s |
   | `MC_fixed_no_rollback_records` | D-7 | a rollback writes no record | 1,631,999 | 83 s |
   | `MC_fixed_relock` | D-6 | the second step only if the lock is still the caller's | 3,897 | 2 s |

6. **The commit planned without the mutex, in the model only.** What each answer means is in
   `without-the-mutexes.md`:

   | Configuration | What | Answer | Distinct states | Time |
   |---|---|---|---|---|
   | `MC_next_ser` | all Serializable: a serial order | holds | 3,287,780 | 158 s |
   | `MC_next_mixed` | writers at any level: a serial order, D-3 does not happen | holds | 302,052 | 18 s |
   | `MC_next_steps` | two transactions, no reduction | holds | 59,188 | 15 s |
   | `MC_next_waits` | nobody gives up waiting: no two wait for each other | holds | 1,284,822 | 63 s |
   | `MC_next_live` | each that began ends | holds | 13,917 | 12 s |
   | `MC_next_fault` | beside a panic at any one call | holds | 2,772,218 | 116 s |
   | `MC_next_gc` | beside a collection, nobody gives up waiting | holds | 6,581,346 | 380 s |
   | `MC_next_external` | with external apply | holds | 1,599,942 | 86 s |
   | `MC_next_one_commits` | rivals with no common written key: one commits | holds | 1,475 | 5 s |
   | `MC_next_tangled` | rivals that also write a common key: one commits | no: `OneCommits` | 6,645 | 6 s |
   | `MC_next_tangled_age` | the same, prewrite waits by age too | no: `OneCommits` | 6,155 | 3 s |
   | `MC_next_tangled_no_rb` | the same, no Rollback records | no: `OneCommits` | 6,821 | 3 s |
   | `MC_next_tangled_both` | the same, both | holds | 293,492 | 19 s |
   | `MC_next_age_waits` | both, writers at any level: no two wait for each other | holds | 135,228 | 11 s |
   | `MC_next_max_age` | beside a collection at `min_active_ts_bounded`: a serial order | no: `SerialOrder` | 785,680 | 51 s |
   | `MC_next_max_age_any` | the same collection, any commit above `start_ts` refuses: no stale read commits | holds | 9,653,206 | 542 s |
   | `MC_next_lists` | the lock given back last: one writer a key, which adds at the newest end | holds | 2,869,046 | 405 s |
   | `MC_next_lists_mixed` | the same, writers at any level, both changes | holds | 285,688 | 19 s |
   | `MC_next_middle` | the lock given back first, as today: records are added at the newest end | no: `AddsNewest` | 1,561,521 | 59 s |
   | `MC_next_other_writer` | the same: only the holder of a key's lock writes to it | no: `HolderWrites` | 444,608 | 17 s |
   | `MC_next_all_ser` | every change of `without-the-mutexes.md`, all Serializable | holds | 2,697,706 | 141 s |
   | `MC_next_all_mixed` | the same, writers at any level | holds | 291,147 | 18 s |
   | `MC_next_all_commits` | the same, nobody gives up waiting: one of three rivals commits, no two wait for each other | holds | 293,253 | 20 s |
   | `MC_next_all_fault` | the same with the fixes of D-1 and D-2, beside a panic at any one call: nothing is left behind | holds | 3,946,031 | 175 s |
   | `MC_next_all_gc` | the same beside a collection, nobody gives up waiting | holds | 6,501,460 | 480 s |
   | `MC_next_all_external` | the same with external apply | holds | 1,345,350 | 93 s |

7. **Checks of the checks.** 32 configurations with one defect planted in the model, each caught
   by the invariant it should violate:

   | Configuration | Violates | Distinct states | Time |
   |---|---|---|---|
   | `MC_seeded_begin_registers_late` | `WatermarkSound` | 786 | 4 s |
   | `MC_seeded_bound_after_walk` | `WatermarkSound` | 1,156 | 4 s |
   | `MC_seeded_cap_answers_now` | `HorizonSettled` | 1,756 | 5 s |
   | `MC_seeded_check_before_lock` | `NoLostUpdate` | 6,388 | 5 s |
   | `MC_seeded_claim_in_two` | `OneHolder` | 23 | 3 s |
   | `MC_seeded_fail_keeps_mutex` | `Deadlock` | 1,218,413 | 52 s |
   | `MC_seeded_gc_keeps_latest_data` | `DataPresent` | 64,046 | 7 s |
   | `MC_seeded_gc_keeps_latest_record` | `KeptAbove` | 1,205,732 | 65 s |
   | `MC_seeded_lock_get_then_insert` | `LockHeld` | 103 | 2 s |
   | `MC_seeded_mutex_kept_live` | `Ends` | 39,506 | 22 s |
   | `MC_seeded_next_looks_early` | `SerialOrder` | 27,362 | 6 s |
   | `MC_seeded_next_no_age` | `OneCommits` | 1,667 | 3 s |
   | `MC_seeded_next_own_lock` | `OneCommits` | 23 | 3 s |
   | `MC_seeded_next_passes_younger` | `SerialOrder` | 2,067 | 4 s |
   | `MC_seeded_next_records_first` | `SerialOrder` | 2,474 | 3 s |
   | `MC_seeded_next_waits_older` | `Deadlock` | 1,147 | 4 s |
   | `MC_seeded_no_newer_check` | `FirstCommitterWins` | 159 | 3 s |
   | `MC_seeded_no_ssi_lock` | `SerialOrder` | 520,532 | 18 s |
   | `MC_seeded_oracle_load_store` | `TsUnique` | 185 | 3 s |
   | `MC_seeded_read_ignores_lock` | `SnapshotRead` | 776 | 4 s |
   | `MC_seeded_read_prewritten` | `NoDirtyRead` | 255 | 4 s |
   | `MC_seeded_resolver_by_lock` | `HalfCommitLocked` | 3,461 | 4 s |
   | `MC_seeded_resolver_keeps_data` | `ResolvedData` | 1,587 | 4 s |
   | `MC_seeded_resolver_never_looks` | `ResolvedWhole` | 3,205 | 4 s |
   | `MC_seeded_rollback_keeps_data` | `NoOrphanData` | 15,568 | 5 s |
   | `MC_seeded_rollback_keeps_lock` | `NoOrphanLock` | 15,383 | 5 s |
   | `MC_seeded_secondaries_first` | `PrimaryDecides` | 589 | 3 s |
   | `MC_seeded_ssi_order` | `SerialAtCommit` | 11,056 | 3 s |
   | `MC_seeded_undo_by_flag` | `HalfCommitLocked` | 1,388 | 4 s |
   | `MC_seeded_undo_lock_first` | `NoOrphanData` | 55,763 | 6 s |
   | `MC_seeded_unlock_before_record` | `HalfCommitLocked` | 856 | 3 s |
   | `MC_seeded_validate_late` | `AllOrNothing` | 6,754 | 3 s |

8. **Recorded runs of the real code** (`traces/`, `harness/`). A private copy of the crate is
   instrumented at the same steps, with a clock reading before and after each call; eleven scenarios,
   two runs each: three threads on the same keys at each isolation level, collections beside a reader
   that keeps its snapshot, external apply with readers at a horizon, an oracle that panics, the lock
   table, and four that take turns so that a rare order of the steps occurs in every run. All 22
   traces are behaviours of the model: 8,515 events, every one matched and the final state compared
   (`traces/RESULTS.txt`). They reach every action of the model that has code behind it
   (`harness/trace-coverage.md`). Every invariant holds in every state of them, except the seven that
   the findings break, and each of these is broken by the run that takes its path (`findings.sh`).
9. **Negative controls of the trace check**: 34 copies of passing traces with one observation
   changed, one event removed or two swapped, and 20 traces of a copy of the crate with one of
   ten defects planted. All are refused.
10. **Reproductions** (`repro/`), against the unmodified crate and its public API, 20 runs of every
    test on this tree and on kovan 0.2.6 (`repro/results/tally.txt`): 21 tests of the eleven defects
    (each fails, which is the reproduction), 13 controls and 5 acceptance tests for the code without
    the mutexes (each passes).

## The defects

All eleven are in `confirmed-bugs.md` with trigger, root cause, reproduction and suggested fixes (none
tested in code). Lines are those of `percolator.rs` unless a file is named. Short form:

| | What | Where | Needs | Reproduced |
|---|---|---|---|---|
| D-1 | A panic inside `commit()` leaves the locks, the data and both registrations for good; after the commit point half of the transaction is readable. A panic in the rollback of `Drop` leaves the registration. The audit's F-5 | 661, 900-908 | an oracle or a storage of the program's own that panics, and a caller that survives it | 20/20, six tests |
| D-2 | A panic of the oracle inside `begin()` leaves a registration nobody owns: no watermark passes it again | 424-427 | the same oracle | 20/20 |
| D-3 | A Serializable commit misses a weaker-level commit whose record comes after its validation | 688-710, 718 | a writer at another level, the default included | timing of the oracle controlled, 20/20, two tests; nothing controlled, 20/20 |
| D-4 | With external apply, a collection at `gc_watermark()` removes the version a reader pinned by `safe_read_ts` needs | 393-398, 347-382 | external apply, a pinned reader and a collection at that time | 20/20 |
| D-5 | A commit with nothing buffered stays in the in-flight registry and pins every later reader | 670-672 | the in-flight registry without external apply | 20/20 |
| D-6 | Locking again a key the transaction holds can overwrite another transaction's lock | `lock_table.rs:51-67`, `storage.rs:120-136` | a direct user of the lock table or the storage | 20/20, two tests |
| D-7 | Rollback records above a key's latest commit are never collected | `storage.rs:215-227`, 890-894 | refused Serializable commits on a key seldom committed | 20/20 |
| D-8 | A transaction that `min_active_ts_bounded` leaves out reads "no value" instead of an error | 62-77, 589-629 | a program that collects at that bound | 20/20 |
| D-9 | A key once written is never forgotten: its Delete record and its entries in two maps stay | `storage.rs:142-155`, 184-197, 215-245 | keys that come and go | 20/20 |
| D-10 | Three sentences of the documents say what the code does not do | 325-329, 333-335, `lib.rs:15` | - | one by a test, 20/20; two by reading |
| D-11 | A transaction that ends on a thread without a kovan thread ID ends the process, or stays registered for good | 900-908, `kovan-map/src/hopscotch.rs:553-558` | all 65,536 thread IDs in use | 20/20, three tests |

The counts are of this tree; 0.2.6 has the same. D-1 to D-10 were first seen by reading the code, D-11
when a first reproduction of D-1 ended the test process. Severity and likelihood: `.bug-severity.md`.

## Where the crate rests on the core

- Every operation of a map pins. At thread-ID exhaustion a pin panics (the core's D-1, D-4, D-5 and D-6 in
  `../kovan/confirmed-bugs.md`), and in this crate that panic comes in the middle of a transaction: D-11
  is what follows. After such a panic was caught, for example in `begin()`, the thread's guards protect
  nothing until the core's D-1 is fixed, and the values this crate reads through them are its versions.
- A `Txn` kept in a thread-local that is destroyed after kovan's own exit meets the core's D-2 and D-3.
- The contract of the maps is assumed: operations on one key are linearizable, and a walk meets every
  entry that is there for its whole length.

## Limits

- **Bounds.** The exhaustive results hold for the sizes searched: two or three transactions of at
  most three operations, one or two keys, one collection (of one key only in `MC_next_gc`,
  `MC_next_all_gc` and the three at `min_active_ts_bounded`), at most one panic. More is sampled by
  the random walks only.
- **Reduction.** Steps that no other thread can tell from the one before are taken at once
  (`spec/MC.tla` says why for each). `MC_steps`, `MC_steps_gc`, `MC_steps_external` and `MC_next_steps`
  are the check of that, with two transactions; for three it is argued.
- **Retry bounds.** In the model `safe_read_ts` looks once before the look that pins, where the code
  looks 40 times, and a walk of the in-flight registry is tried twice, where the code tries 64 times;
  `MC_sim_external` has the numbers of the code. A backoff may give up at any look, but for the
  configurations with `GivesUp <- Never`, where nobody does: the questions of who commits and who
  waits need that, and four with a collection have it for their size (`MC_max_age_ser`, `MC_next_gc`,
  `MC_next_all_gc`, `MC_next_max_age_any`). How long a backoff sleeps is not modeled.
- **Four searches are cut** by a constraint: `MC_hunt_horizon`, `MC_seeded_gc_keeps_latest_data` and
  `MC_seeded_gc_keeps_latest_record` (one writer ends before anything else begins), `MC_next_max_age`
  (the collection begins once the blind writer has ended). Each is a search for a counterexample; no
  configuration that is expected to hold is cut.
- **Transaction IDs are taken as distinct.** `begin` draws 122 random bits from the operating system
  and nothing checks for a clash; two transactions with one ID would take each other's lock for
  their own. That is by reading: no run and no model covers it.
- **Sequential consistency.** The model has one order of all steps. The crate's own atomics were read
  for their orderings (`analysis-report.md`), not checked by a tool.
- **Not modeled**: the inside of the maps and of `kovan`; memory (D-7, D-9), documents (D-10), thread IDs
  and a process that ends (D-11); several `KovanMVCC` over one storage; a store that is not empty when
  its oracle starts; a `Txn` that is leaked (`mem::forget`), which keeps its locks and its registration;
  a storage of the program's own that breaks its contract.
- **Traces** show that the recorded runs are behaviours of the model. A panic of a storage is
  model-checked and reproduced, not recorded. The model's resolver has no code in the crate.
- **Severity** is a judgement from the reproductions, not a measurement in a program that uses the crate.

## How it was run

- By hand, following Specular's phases (code analysis, spec, harness, validation, confirmation,
  classification), not through its agent pipeline.
- Everything is under `autospec/kovan-mvcc/`. The crate is not modified by the check: instrumentation
  and planted defects go into private copies.
- TLC and the Rust runs were done on a second machine (16 threads) that had other work at the same
  time; the seconds in the tables say so much and no more.
- With four workers a search that ends at a violation stops at a slightly different number of states
  each time; a complete search gives the same number every time.
- `spec/RESULTS.txt` was made in parts, all on 2026-12-24; its first lines say which. After the
  first part the model's resolver was corrected, and what the model does after a panic with the
  suggested fix of D-1. Every configuration that has either was run again. The others do not depend
  on it; five of them were run again at the end all the same, with the same number of states.
- The committed files were then exported to an empty directory and a sample of every part was run
  from there: eight configurations as expected, one new run of each of the eleven scenarios accepted,
  and one run of the reproductions with the same results as in the tally.

## Run it again

```
export TLA2TOOLS=<Specular>/lib/tla2tools.jar COMMUNITY=<Specular>/lib/CommunityModules-deps.jar
cd autospec/kovan-mvcc/spec
./check.sh 4                                      # all 99 configurations: 116 minutes here
ONLY='^MC_next' ./check.sh 4                      # only the commit planned without the mutex
cd ../harness && ./run.sh 2                       # record the traces of the instrumented code
cd ../spec && ./validate.sh ../traces/*.json      # each PASS
./findings.sh ../traces                           # the findings' runs break what they should
./controls.sh ../traces                           # each refused
cd ../repro && cargo test --release --no-fail-fast   # test_bug*: each fails, that is the reproduction
./run.sh 20 [tree of another release]             # the tally
```

Java 21 or docker is needed for TLC (`run.sh` uses the image `eclipse-temurin:21-jre` when there is
no Java).

## Files

| Path | What |
|---|---|
| `modeling-brief.md`, `analysis-report.md`, `defect-ledger.json` | the code analysis |
| `without-the-mutexes.md` | the commit and the version lists planned in place of the mutexes: what holds, what the sketch gets wrong, what the new code has to keep |
| `spec/*.tla` | the model: `mvcc_state`, `mvcc_txn` (a transaction), `mvcc_env` (registries, collector, resolver), `base` (invariants), `MC` (bounds, programs), `lock_table`, `Trace` and `Trace_lock` (trace validation) |
| `spec/*.cfg`, `spec/check.sh`, `spec/RESULTS.txt`, `spec/counterexamples/` | configurations, the batch, its results, the counterexamples one line a step |
| `spec/brief-coverage.md`, `spec/instrumentation-spec.md`, `spec/changelog.md`, `spec/bug-report.md` | what each configuration covers; each trace event, its line of code and what is checked; what changed in the model and why; the seven violations |
| `harness/` | the instrumentation script, the recorder, the scenarios |
| `traces/` | the traces, those of the planted defects, `RESULTS.txt` |
| `repro/` | reproductions of the eleven defects, controls, `tests/acceptance.rs`, `results/tally.txt` |
| `confirmed-bugs.md`, `confirmation/D-*/` | the defects in full; a note and a machine-readable record for each |
| `spec/findings.json`, `spec/persistent-findings/` | the seven violations, and all eleven defects as Specular keeps them, for a later run |
| `.bug-severity.md`, `.summary-findings.md` | severity and likelihood; the findings in one line each |
