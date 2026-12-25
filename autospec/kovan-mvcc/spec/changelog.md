# Changelog of the model

What changed after the first draft of each module, and why. The model was read against the code
line for line before the first run; no action of a transaction was changed afterwards.

## Round 1 - Model checking

- [fix-inv] LockHeld: a transaction that is dead no longer counts (a resolver removes its locks).
- [fix-inv] WatermarkSound: a transaction whose `commit` returned and whose embedder has yet to
  apply it is not active any more (external apply), so a watermark may be above its `start_ts`.
  What that costs a pinned reader is HorizonKept's (D-4).
- [fix-inv] KeptAbove added: what `storage.rs:220-222` says of `gc_writes`.
- [fix-inv] ResolvedWhole split: whole or nothing, and (ResolvedData) no data left.
- [fix-spec] Unwind: a panic in the rollback of a failed commit is followed by nothing (the flag
  is set), a panic in `Drop`'s own rollback ends it there. The first draft ended both alike.
- [fix-inv] SerialOrder: with levels mixed, a transaction's own reads count only when it is
  Serializable (Adya, Liskov and O'Neil). All-Serializable histories mean the same as before.
- [bug] D-1, D-2, D-3, D-4, D-5, D-6, D-8: each hunt violates the invariant it is for.
- Seed `release_forgets_one` (a failed prewrite leaves the first lock it took) broke nothing and
  was replaced by `rollback_keeps_lock`: the rollback that follows removes every lock of the
  transaction again (883-886), so the release in prewrite is not what keeps the keys free.

## Round 1 - Trace validation

- [fix-harness] The threads of a scenario ran one after another, since a transaction takes less
  than a time slice: the recorder sleeps up to 64 microseconds after one event in four.
- [fix-harness] `unwind`: the commit whose oracle panics is tried until it gets that far (a rival
  may hold a lock and fail it before).
- Every trace was accepted by the model as written.

## Round 2 - Negative controls

- [fix-spec] Final (`Trace.tla`): every transaction of the model has to have ended. Without it a
  trace whose `Unwind` event was removed was accepted.
- [fix-harness] `external`: one writer stays in flight until a reader was answered, so that every
  run reaches the 40th look; before, the planted defect `cap_answers_now` was not reached and its
  runs were accepted.

## Round 3 - The findings' runs

- [fix-harness] Scenarios `late`, `pinned` and `aged` added: D-3, D-4 and D-8 in every run.
- [fix-harness] `locks` goes on until a holder found another transaction's lock in the place of
  its own: D-6 in every run.

- [fix-harness] `queued` added: the trace of a planted defect (the mutex is not taken) had been
  accepted once, because no two Serializable commits met in that run. In `queued` they always do.

## Round 4 - Searches that did not end, seeds that could not fail

- `MC_hunt_horizon` had not ended after 600 s (17,032,424 distinct states): constraint `OneFirst`,
  one writer ends before anything else begins. The same for `MC_seeded_gc_keeps_latest_record`.
- `MC_seeded_gc_keeps_latest_data`: its second form had two writers and no reader, and DataPresent
  is about reads, so nothing could violate it. A reader was added, and `OneFirst`.
- [fix-spec] Liveness: `MC_live` had no two Serializable transactions that wait for each other, and
  the first `MC_seeded_mutex_kept_live` could not fail its validation (its transactions read and
  wrote one key, so prewrite failed before it). `MC_live` now runs two transactions of any of seven
  programs; `MC_live_mutex` is new, and the seed runs its programs.
- D-11 is not in the model: a panic while unwinding ends the process, and with it every state the
  invariants speak of. The comment that named a missing thread ID among the panics of `Unwind` was
  wrong and went.

## Round 5 - The commit planned without the mutex

- The Serializable commit sketched for the removal of the mutexes was added to the model, off
  unless a configuration turns it on (`Fixed`: `next`, `age`, `no_rb`, `undo_first`). The steps of
  today's commit are as before, and so are the results of the configurations that ran on both forms.
- [fix-spec] The first form of the new validation let a transaction that waits at one key look at
  another one: two of them could then wait for each other without a deadlock for TLC to see. The
  wait is a state of its own now, at one key (`nx_wait`).
- [fix-inv] OneCommits, HolderWrites, AddsNewest added, each with a configuration that breaks it.
- `MC_seeded_next_looks_early` broke nothing with two transactions; it takes a third one, a reader
  or a writer that reads.
- The sketch looks at the latest commit at or before `commit_ts`, the crate at the latest of all.
  `MC_next_max_age` asks whether that matters when a collection leaves the committing transaction
  out: it does. `any_newer` (`Fixed`) is the crate's look in the planned commit.
- `next_waits_older` added to the planted defects, since nothing showed that a deadlock of the
  planned commit would be found. `MC_next_all_*` added: every change at once.
- Sizes, so that each search ends well inside its ten minutes. `MC_gc` with a writer that reads and
  writes back had not ended after six and a half minutes (16,461,790 distinct states): that writer
  has a configuration of its own, `MC_gc_rewrite`. The reader reads once (`MC_steps_gc` has the one
  that reads twice). `MC_gc_fresh` lost its Delete. `MC_next_gc` collects one key of the two.
  `MC_gc_keys` had one writer that commits, so no collection found a version to remove: two now.
  `MC_max_age_ser` held with both sides of a write skew and a blind writer (18,167,254 distinct
  states), but took 555 s: now one side, two blind writers, and nobody gives up waiting. The search
  for the counterexample of `MC_next_max_age` is cut short by `LateCollection`.

## Round 6 - The first run of every configuration

Three of them had been written and described, and not run before. All three descriptions were wrong
in part:

- [fix-spec] `MC_resolver` violated HalfCommitLocked. Its resolver went by the primary's lock alone,
  as Percolator does, and rolled back a transaction that had stopped between its primary's record
  and the removal of that lock. It looks for the record now. The first form is a planted defect,
  `MC_seeded_resolver_by_lock`, and a warning to embedders (`bug-report.md`).
- [fix-inv] `MC_fixed_panic` violated AllOrNothing: a commit that panics after its commit point, and
  that the suggested fix of D-1 finishes, has answered no `Ok` and is there in full. The invariant
  has a clause for it. Without the fix no transaction ends that way ("dead" instead of "done"), so
  the clause changes nothing for the other configurations.
- The suggested fix of D-1 was not whole. With that clause `MC_fixed_panic` violated NoOrphan, its data:
  `rollback` gives a key's lock back before it removes the value, so a panic between the two leaves
  the value, and the second rollback, that of `Drop`, passes the key by. The fix now includes
  `undo_first`; the first form is `MC_seeded_undo_lock_first`.
- `MC_seeded_undo_by_flag` added: the model sets its "committed" mark in the same step as the primary's
  record. Code that sets a flag after the call does not, when the call writes the record and panics.
- `MC_hunt_panic_drop` and `MC_fixed_panic_drop` added: the storage panics in the rollback of a
  transaction that is dropped without a commit, and the registration stays (D-1, second part).
- [fix-inv] `MC_next_all_fault` with the fixes of D-1 and D-2 violated AddsNewest: when the panic falls
  between a key's record and the removal of its lock, `Drop` writes the record again. The crate's tree
  replaces the equal entry. The invariant allows a record that is there already, after a panic only,
  and `../without-the-mutexes.md` names it as a requirement of the new list.
- Sizes: `MC_gc_rewrite` (three transactions) and `MC_resolver` (any of three readers) did not end in
  600 s on a machine with other work (10,845,810 and 10,046,306 distinct states). The first has two
  of the writers of `MC` and two keys now, the second one reader. `MC_next_all_gc` did not end either
  (9,067,039): in it and in `MC_next_gc` nobody gives up waiting now.

## Result

99 configurations, 99 as expected. Every trace of the crate is accepted, every tampered one and every one of a planted
defect refused (`../traces/RESULTS.txt`). The numbers are in `RESULTS.txt`.
