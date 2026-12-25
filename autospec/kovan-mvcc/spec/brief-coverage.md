# Brief coverage

Where each entry of `../modeling-brief.md` shows up in the spec. The "enabled in" column is
read from the configuration files, not from memory. Results and sizes are in `RESULTS.txt`.

## Scenarios (brief, section 2)

| Scenario | Configurations | Notes |
|---|---|---|
| 1. A commit among readers and writers of the same keys | `MC`, `MC_rivals`, `MC_any`, `MC_steps`; `MC_live`, `MC_live_mutex`, `MC_live_premise`; `MC_sim` | Two or three transactions, two keys, every order of the steps. More transactions, keys and operations are sampled by `MC_sim`, not searched to their end. |
| 2. Serializable validation | `MC_ser` (all Serializable, holds); `MC_hunt_mixed` (a writer at the default level, D-3); `MC_fixed_mixed`, `MC_fixed_ser` (the suggested fix); `MC_one_commits` (of rivals, one goes through); the commit planned without the mutex, below | In `MC_any` and `MC_steps` two transactions run at any two levels; D-3 needs three. |
| 3. A transaction that stops or unwinds | `MC_fault` (one call panics, any call: the others stay right); `MC_hunt_panic_commit`, `MC_hunt_panic_drop` (D-1), `MC_hunt_panic_begin` (D-2); `MC_resolver`, `MC_hunt_resolver_live`; `MC_fixed_panic`, `MC_fixed_panic_drop`; `MC_sim_fault` | A transaction that stops for good at a step without a panic needs no configuration of its own: every state of every search is one in which any transaction may never step again, and the safety properties hold in it. |
| 4. Garbage collection | `MC_gc`, `MC_gc_rewrite`, `MC_gc_fresh`, `MC_gc_keys`, `MC_steps_gc`; `MC_hunt_max_age` (D-8); `MC_fixed_no_rollback_records` (a suggested fix of D-7); `MC_sim` | One collection a run: with three transactions no second one finds a version to remove. `MC_sim` runs up to three. D-7 and D-9 are about memory and are not in the model: read from the code, measured by reproduction. |
| 5. External apply | `MC_external`, `MC_standalone`, `MC_no_epoch`, `MC_steps_external`; `MC_hunt_horizon` (D-4), `MC_hunt_empty_commit` (D-5); `MC_fixed_empty_commit`; `MC_sim_external` | The retry bounds are 2 and 1 instead of 64 and 40, except in `MC_sim_external`, which has the code's. |
| 6. The lock table | `MC_locktable`, `MC_hunt_relock` (D-6), `MC_fixed_relock` | A module of its own (`lock_table.tla`). |

## Invariants (brief, section 5)

"All" is each of the 50 configurations of `MC.tla` that are neither seeded nor for liveness, and
do not ask one question of their own (`MC_one_commits`, `MC_next_one_commits`, `MC_next_tangled`,
`_tangled_age`, `_tangled_no_rb`, `MC_max_age_ser`, `MC_next_max_age`, `_max_age_any`,
`MC_next_middle`, `MC_next_other_writer`). The last column names the planted defect, or the finding,
that shows the invariant can fail.

| Invariant | Targets | Enabled in | Shown to fail by |
|---|---|---|---|
| TypeOK, ReadHoldsNoLock | the model itself | all | not shown (below) |
| TsUnique | Scenario 1 | all | `oracle_load_store` |
| NoDirtyRead | Scenario 1 | all | `read_prewritten` |
| SnapshotRead | Scenario 1 | all | `read_ignores_lock`; D-8 |
| FirstCommitterWins | Scenario 1 | all | `no_newer_check` |
| NoLostUpdate | Scenario 1 | all | `check_before_lock` |
| SerialOrder | Scenario 2 | all but the three random walks; next_max_age | `no_ssi_lock`; D-3; `MC_next_max_age` |
| SerialWhenAll | Scenario 2 (added: SerialOrder when every transaction is Serializable) | sim, sim_fault | as SerialOrder |
| SerialAtCommit | Scenario 2 (added: the order the code means) | ser, max_age_ser, fixed_ser, fixed_no_rollback_records, next_ser, next_waits, next_lists, next_tangled_both, next_max_age_any, next_all_ser, next_all_commits | `ssi_order` |
| PrimaryDecides | Scenarios 1, 3 | all | `secondaries_first` |
| AllOrNothing | Scenarios 1, 3 | all | `validate_late` |
| HalfCommitLocked | Scenarios 1, 3 (added: half a commit is never readable) | all | `unlock_before_record`, `resolver_by_lock`, `undo_by_flag`; `MC_hunt_resolver_live` |
| LockHeld | Scenarios 1, 3 | all but hunt_resolver_live | `lock_get_then_insert` |
| DataPresent | Scenario 4 | all | `gc_keeps_latest_data` |
| WatermarkSound | Scenario 4 | gc, gc_rewrite, gc_fresh, gc_keys, steps_gc, next_gc, next_all_gc, hunt_horizon, sim | `begin_registers_late`, `bound_after_walk` |
| KeptAbove | Scenario 4 (added) | gc, gc_rewrite, gc_fresh, gc_keys, steps_gc, next_gc, next_all_gc, hunt_horizon, sim | `gc_keeps_latest_record` |
| HorizonSettled | Scenario 5 | external, standalone, no_epoch, steps_external, next_external, next_all_external, hunt_horizon, hunt_empty_commit, fixed_empty_commit, sim_external | `cap_answers_now` |
| HorizonKept | Scenario 5 | hunt_horizon | D-4 |
| NoOrphan (its four parts below, and the mutex) | Scenarios 1, 3, 5 | all but fault, next_fault, resolver, sim_fault, hunt_resolver_live and the hunts of D-1, D-2, D-4, D-5, D-8 | its parts |
| NoOrphanLock | Scenario 3 | hunt_panic_commit; in NoOrphan | `rollback_keeps_lock`; D-1 |
| NoOrphanData | Scenarios 1, 3 | in NoOrphan | `rollback_keeps_data`, `undo_lock_first` |
| NoOrphanActive | Scenarios 3, 4 | hunt_panic_begin, hunt_panic_drop; in NoOrphan | D-1, D-2 |
| NoOrphanInflight | Scenario 5 | hunt_empty_commit; in NoOrphan | D-5 |
| ResolvedWhole | Scenario 3 (added) | resolver, sim_fault | `resolver_never_looks` |
| ResolvedData | Scenario 3 (added) | resolver | `resolver_keeps_data` |
| no deadlock (TLC's own check) | the mutex is given back; no two wait for each other | every configuration of `MC.tla` but `MC_seeded_mutex_kept_live` | `fail_keeps_mutex`, `next_waits_older` |
| Ends (liveness) | Scenario 1 | live, live_mutex, next_live | `mutex_kept_live`; its premise by `MC_live_premise` |
| OneHolder | Scenario 6 | locktable, fixed_relock, hunt_relock | `claim_in_two`; D-6 |
| OneCommits | the commit without the mutex (added): of transactions that wait for each other's keys and never give up, one commits | one_commits, next_one_commits, next_tangled, next_tangled_age, next_tangled_no_rb, next_tangled_both, next_all_commits | `next_own_lock`, `next_no_age`; `MC_next_tangled` |
| HolderWrites | the version lists (added): only the holder of a key's lock adds to its lists | next_lists, next_lists_mixed, next_other_writer, next_all | `MC_next_other_writer` (today's order of the rollback) |
| AddsNewest | the version lists (added): what is added is the newest of its list | next_lists, next_lists_mixed, next_middle, next_all | `MC_next_middle` (with Rollback records) |
| LockTypeOK | the model itself | locktable, fixed_relock, hunt_relock | not shown |

`Trace.cfg` and `Trace_lock.cfg` enable them on every state of a validated trace, with three
that depend on the run (`SerialRun`, `SnapshotRun`, `WatermarkRun` in `Trace.tla`), and without
those the findings break; `findings.sh` shows each of these broken by its recorded run.

`TypeOK`, `LockTypeOK` and `ReadHoldsNoLock` say nothing about the code. The first two say what
the variables hold; the third justifies a branch the model leaves out (551-557, a read that
meets its own transaction's lock). No defect is planted for them.

## Model-checkable questions (brief, section 6.1)

| Question | Answer | Configuration | Reachable in it |
|---|---|---|---|
| MC-1: a dirty read, a read off its snapshot, a lost update, half a commit at any mix of levels | no | `MC`, `MC_rivals`, `MC_any`, `MC_steps` | yes: the seeds of the five invariants use the same programs |
| MC-2: serializable when all are Serializable | yes | `MC_ser` | yes: `MC_seeded_no_ssi_lock` runs the same programs without the mutex and finds a cycle |
| MC-3: and with a writer at a weaker level | no (D-3) | `MC_hunt_mixed` | the counterexample |
| MC-4: what a transaction that unwinds leaves behind | locks, data, both registrations (D-1); an ownerless registration (D-2) | `MC_hunt_panic_commit`, `MC_hunt_panic_drop`, `MC_hunt_panic_begin` | the counterexamples |
| MC-5: does it make another read a torn or uncommitted state | no: the others' reads and commits stay right | `MC_fault` | yes: a panic at each of the 25 places a call is made |
| MC-6: can an embedder resolve the locks of a dead holder, of a live one | of a dead one yes, going by the primary's record and not by its lock; of a live one no: the holder commits after its primary was rolled back | `MC_resolver`, `MC_hunt_resolver_live` | yes: the seeds of the resolver; the counterexample |
| MC-7: can a watermark pass a transaction that begins, reads or commits during its walk | no | `MC_gc`, `MC_gc_rewrite`, `MC_gc_fresh`, `MC_gc_keys`, `MC_steps_gc` | yes: `MC_seeded_begin_registers_late`, `MC_seeded_bound_after_walk` |
| MC-8: can `safe_read_ts` answer a horizon above a commit that is not applied | no | `MC_external`, `MC_standalone`, `MC_steps_external` | yes: `MC_seeded_cap_answers_now` |
| MC-9: can the watermark pass the horizon a registered reader is pinned to | yes (D-4) | `MC_hunt_horizon` | the counterexample |
| MC-10: can the lock table answer `Ok` to two transactions for one key | yes (D-6), only when one of them locks a key it holds already | `MC_hunt_relock`, `MC_locktable` | the counterexample |

MC-6 is about a resolver the crate does not have. It is modeled because the crate has the errors
for it (`PrimaryLockMissing`, `PrimaryLockMismatch`), because D-1 makes one necessary, and
because the answers are a warning to whoever writes one: `commit_primary` checks its lock (818),
writes its record (839) and removes the lock (842) in three calls, which are one step in Percolator.

`MC_no_epoch` is a question the brief did not have. `InflightWriteRegistry::min_ts` retries its
walk until the epoch stays the same; `ActiveTxnRegistry::min_active_ts` walks once. The model
says the retry is not needed as long as the map's walk keeps its contract (it meets every entry
that is there for its whole length), which is also what `gc_watermark` rests on.

## The commit planned without the mutex

Both kinds of mutex in the crate are to go. The model has the Serializable commit sketched for
that (`Fixed "next"`), a rule of age for prewrite (`"age"`), a rollback that writes no record
(`"no_rb"`), one that gives the key's lock back last (`"undo_first"`), and the look of today at the
latest commit of all instead of the latest up to `commit_ts` (`"any_newer"`); all are off where the
code of today is checked. What came out, and what it means for the new code:
`../without-the-mutexes.md`.

| Question | Answer | Configuration |
|---|---|---|
| Is it serializable, with every transaction Serializable, with writers at weaker levels, beside a panic, a collection at `gc_watermark`, external apply | yes | `MC_next_ser`, `_mixed`, `_fault`, `_gc`, `_external`; `_steps` without the reduction |
| Do two of them wait for each other, or for good | no | `MC_next_waits`, `MC_next_live` |
| Does one of the rivals always go through, as with the mutex | two that cross: yes. Three, or two that also write one key: no | `MC_next_one_commits`; `MC_next_tangled` |
| What gives that back | the rule of age and no Rollback records, both; neither alone | `MC_next_tangled_both`; `_tangled_age`, `_tangled_no_rb`; `MC_next_age_waits` (no deadlock) |
| Is it still serializable when a collection at `min_active_ts_bounded` leaves a committing transaction out, as the crate is | no: its look ends at `commit_ts`, and the commit it should find can be gone. Yes when any commit above `start_ts` refuses | `MC_max_age_ser` (the crate); `MC_next_max_age`; `MC_next_max_age_any` |
| Who adds to a key's version lists, and where | the holder of its lock, at the newest end, once a rollback writes no record and gives the lock back last | `MC_next_lists`, `MC_next_lists_mixed`; `MC_next_middle`, `MC_next_other_writer` show each condition is needed |

All of these changes together (`MC_next_all_*`): every invariant holds, with every transaction
Serializable, with writers at any level, beside a panic, a collection and external apply, and of
three rivals one commits.

Six planted defects belong to it, each a way to write it wrong: `MC_seeded_next_looks_early`
(the look before `commit_ts`), `_next_records_first` (the record before the lock),
`_next_passes_younger` (a younger holder is passed over): SerialOrder; `_next_own_lock` (its own
lock counts as another's), `_next_no_age` (every lock found fails the commit): OneCommits;
`_next_waits_older` (every lock found is waited for): a deadlock.

## Checks of the checks

One defect planted in the model for each invariant (`Seeded`, in `mvcc_txn.tla`, `mvcc_env.tla`
and `lock_table.tla`), 26 configurations. Each is named after its defect and has to be violated:

| Configuration | Defect planted | Has to violate |
|---|---|---|
| `MC_seeded_oracle_load_store` | the oracle loads its counter and stores it in two steps | TsUnique |
| `MC_seeded_read_prewritten` | a read answers the value under a lock | NoDirtyRead |
| `MC_seeded_read_ignores_lock` | a read does not look at the lock | SnapshotRead |
| `MC_seeded_no_newer_check` | prewrite does not look for a newer record | FirstCommitterWins |
| `MC_seeded_check_before_lock` | prewrite looks for a newer record before it holds the locks | NoLostUpdate |
| `MC_seeded_no_ssi_lock`, `MC_seeded_ssi_order` | Serializable commits do not take the mutex | SerialOrder; SerialAtCommit |
| `MC_seeded_secondaries_first` | the secondaries' records before the primary's | PrimaryDecides |
| `MC_seeded_validate_late` | validation after the commit point | AllOrNothing |
| `MC_seeded_unlock_before_record` | a secondary's lock goes before its record is there | HalfCommitLocked |
| `MC_seeded_lock_get_then_insert` | a lock is looked up, then written | LockHeld |
| `MC_seeded_gc_keeps_latest_data` | `gc_data` keeps the latest data, committed or not | DataPresent |
| `MC_seeded_gc_keeps_latest_record` | `gc_writes` keeps the latest record, a Rollback too | KeptAbove |
| `MC_seeded_begin_registers_late` | `begin` registers once it has its `start_ts` | WatermarkSound |
| `MC_seeded_bound_after_walk` | `gc_watermark` loads its bound after the walk | WatermarkSound |
| `MC_seeded_cap_answers_now` | `safe_read_ts` answers `oracle_now` at its cap | HorizonSettled |
| `MC_seeded_rollback_keeps_data`, `MC_seeded_rollback_keeps_lock` | a rollback leaves the data; the lock | NoOrphanData; NoOrphanLock |
| `MC_seeded_undo_lock_first` | the suggested fix of D-1 with the crate's order in the rollback, the lock before the data: a panic between them | NoOrphanData |
| `MC_seeded_undo_by_flag` | the suggested fix of D-1 with a flag set after the primary's `put_write`: that call writes the record and panics | HalfCommitLocked |
| `MC_seeded_fail_keeps_mutex`, `MC_seeded_mutex_kept_live` | a failed Serializable commit keeps the mutex | a deadlock; Ends |
| `MC_seeded_resolver_by_lock` | the resolver goes by the primary's lock alone, as in Percolator | HalfCommitLocked |
| `MC_seeded_resolver_never_looks`, `MC_seeded_resolver_keeps_data` | the resolver does not look at the primary's record; leaves the data | ResolvedWhole; ResolvedData |
| `MC_seeded_claim_in_two` | `try_lock` looks the key up, then inserts | OneHolder |

The seven known defects are checks of the same kind: each `MC_hunt_*` configuration is expected
to violate the invariant of its finding, and each suggested fix that the model has (`Fixed`) is
expected to hold on the same programs.

## Reduction

A transaction's steps that no other thread can tell from the one before are taken at once
(`Quiet` in `MC.tla`, which says why for each). `MC_steps`, `MC_steps_gc`, `MC_steps_external` and
`MC_next_steps` have it off, with two transactions each, and so have the random walks.
Alike transactions are one under symmetry, except where the property is a liveness one.
`MC_hunt_horizon`, `MC_seeded_gc_keeps_latest_data` and `MC_seeded_gc_keeps_latest_record` are
cut short by a constraint (`OneFirst`: one writer has ended before anything else begins), since
their violations need a version to start from and lie too deep otherwise. `MC_next_max_age` is cut
short by another (`LateCollection`: the collection begins once the blind writer has ended). They are
searches for a counterexample, not proofs of anything; no configuration that is expected to hold has
a constraint.

## Changes from the brief, made while writing the spec

- **SerialOrder with mixed levels** is the condition of Adya, Liskov and O'Neil
  ("mixing-correct"): a transaction's own reads count only when it is Serializable. The brief
  said "no cycle" without saying whose edges count.
- **HalfCommitLocked, KeptAbove, SerialAtCommit, ResolvedWhole, ResolvedData** were added: each
  says what the code relies on more directly than the property it serves.
- **NoOrphan** became four, so that each finding breaks one of its own.
- **`MC_no_epoch`** was added (above).
- **OneCommits, HolderWrites and AddsNewest**, and the planned commit, were added when the removal
  of the mutexes was decided.

## Not covered

- Memory orderings: the model is sequentially consistent (`../analysis-report.md` has the
  argument for the code).
- The inside of the maps, their contract is assumed: single-key operations are linearizable, a
  walk meets every entry that is there for its whole length. The traces check the second for the
  walks they contain.
- More than three transactions, two keys or one collection: sampled by the random walks only.
  Random walks find violations; they do not show that there is none.
- D-7 and D-9 (memory), D-10 (documents), D-11 (a panic while unwinding ends the process).
- Several `KovanMVCC` over one storage; a storage that is not empty when the oracle starts.
- The number of looks and the sleeps of the backoff: a read may give up at any look. In the
  configurations with `GivesUp <- Never` nobody does, which is the other end: those that ask who
  commits or who waits, and four with a collection, for their size (`MC_max_age_ser`, `MC_next_gc`,
  `MC_next_all_gc`, `MC_next_max_age_any`).
