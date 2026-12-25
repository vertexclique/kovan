# Brief coverage

Where each entry of `../modeling-brief.md` shows up in the spec. The "enabled in" column is
read from the configuration files, not from memory. "The full set" stands for the twelve
configurations that enable every safety invariant: `MC`, `MC_two_each`, `MC_three`,
`MC_vars3`, `MC_unreduced`, `MC_three_vars3`, `MC_reread`, `MC_swallow`, `MC_nested_apart`,
`MC_repair_retire_last`, `MC_repair_retire_last_panic`, `MC_sim`.

## Scenarios (brief, section 2)

| Scenario | Configurations | Notes |
|---|---|---|
| 1. What a running attempt sees | `MC`, `MC_two_each`, `MC_three`, `MC_vars3`, `MC_three_vars3`, `MC_reread` (repeated loads), `MC_swallow` (a closure that goes on after a refused load); `weak*` for the orderings; the seeds `no_rv_check`, `no_post_check`, `reread_unvalidated`, `publish_first`, `early_clock` | The three loads of `load` are three steps. The clone is not a step of its own: a node never changes, and the attempt's guard holds it. That it was loaded before it was retired is checked at the pointer's load. |
| 2. Commits against commits | The same, and the seeds `skip_validation`, `commit_at_wv`, `no_lock_check`, `blind_lock`, `keep_locks`, `clock_stuck`, `late_abort`, `retire_linked`, `retire_twice`; `MC_info_clock_after_validation` and `weak_clock_late*` for the comment's proposal | `MC_vars3` and `MC_three_vars3` are there for the order of the locks and for what is given back in the middle of it. |
| 3. User code that runs while a commit holds its locks | `MC_hunt_dtor_in_commit`, `_live` (STM-1); `MC_hunt_dtor_panic` (STM-2); `MC_rest_dtor_in_commit`, `MC_rest_dtor_panic`; the repair: `MC_repair_retire_last`, `_live`, `_panic` | One destructor's transaction inside a commit in the searches, up to three in `MC_sim_inner`. |
| 4. A transaction inside a closure | `MC_hunt_nested`, `_live` (STM-4); `MC_rest_nested`; `MC_nested_apart` | `MC_nested_apart` is the other half: an inner transaction on a variable the outer one stays away from disturbs nothing. |
| 5. One variable, two engines | `MC_hunt_engines_update`, `_snapshot`, `_stuck` (STM-3); `MC_rest_engines` | One configuration for each of the three effects. |
| 6. Aborts, hooks, panics, progress | The full set; the seeds `hooks_first`, `rollback_too`, `stale_rv`; `MC_live_*` | STM-5, a hook that panics, is not in the model (code reading and a test). |

A `MC_hunt_*` configuration stops at its finding. The `MC_rest_*` ones go on from there, with any
closure and without the invariant the finding breaks: they say what it leaves as it should be.

`MC_sim` and `MC_sim_inner` run random walks over three threads, three variables and up to
six or nine attempts a thread, for depth and width the searches do not reach. Random walks
find violations; they do not show that there is none.

## Invariants (brief, section 5)

The full set and `Trace.cfg` enable all fifteen (a trace has Serializable and Opaque checked on
its last state, which is enough: the graph only grows). The last column says where else.

| Invariant | Defined in | Targets | Also enabled in |
|---|---|---|---|
| Serializable | `base.tla` | Scenarios 2, 5 | hunt_engines_snapshot, rest_{dtor_in_commit, dtor_panic, nested}, seeded_skip_validation |
| Opaque | `base.tla` | Scenario 1 | rest_{dtor_in_commit, dtor_panic, nested}, seeded_{no_post_check, reread_unvalidated, publish_first, early_clock} |
| SnapshotAtRv | `base.tla` | Scenario 1 | rest_{dtor_in_commit, dtor_panic, nested}, seeded_no_rv_check |
| CommitAtWv | `base.tla` | Scenario 2 | rest_{dtor_in_commit, dtor_panic, nested}, seeded_commit_at_wv |
| NoLostUpdate | `base.tla` | Scenarios 2, 5 | hunt_engines_update, rest_{dtor_in_commit, dtor_panic, nested}, seeded_no_lock_check |
| VersionsGrow | `base.tla` | Scenario 2 | rest_{dtor_in_commit, dtor_panic, nested}, seeded_clock_stuck |
| LockOwned | `base.tla` | Scenarios 2, 3, 6 | hunt_{dtor_in_commit, dtor_panic, nested}, rest_{dtor_in_commit, engines, nested}, seeded_{blind_lock, keep_locks} |
| AbortNoTrace | `base.tla` | Scenario 6 | rest_{dtor_in_commit, engines, nested}, seeded_late_abort |
| LoadsLiveNode | `base.tla` | Scenario 1 | the four rest_*, seeded_retire_linked |
| RetiredOnce | `base.tla` | Scenario 2 | the four rest_*, seeded_retire_twice |
| HooksRight | `base.tla` | Scenario 6 | rest_{dtor_in_commit, engines, nested}, seeded_{hooks_first, rollback_too} |
| AbortHasCause | `base.tla` | Scenarios 5, 6 | hunt_engines_stuck, rest_{dtor_in_commit, nested}, seeded_stale_rv |
| NoSelfDeadlock | `base.tla` | Scenario 3 | hunt_dtor_in_commit, rest_{dtor_panic, engines, nested} |
| NoSelfDoom | `base.tla` | Scenario 4 | hunt_nested, rest_{dtor_in_commit, dtor_panic, engines} |
| TypeOK | `base.tla` | the model itself (added) | every hunt that has invariants, the four rest_*, seeded_inner_counts, `Trace_finding.cfg` |
| Terminates | `base.tla` | Scenarios 3, 4, 6 | live_{update, transfer, ring, onesided, cross, starved_reader}, hunt_{dtor_in_commit, nested}_live, repair_retire_last_live, seeded_keep_locks_live |
| Serializable, Opaque, NoLostUpdate, NodesKnown | `weak.tla` | Scenarios 1, 2 with the orderings of the code | weak, weak_two, weak_tell, weak_observers, weak_clock_late_fence, weak_info_relaxed; one each in weak_clock_late and weak_needs_* |

`MC_info_clock_after_validation` enables all but CommitAtWv, and `MC_sim_inner` all but
NoSelfDoom: its transactions inside a closure may start one on the same variable, which is STM-4.
NodesKnown (added in `weak.tla`): a thread reads or retires a node only when the node's
initialization happens before that.

## Model-checkable questions (brief, section 6.1)

| Question | Expected | Configuration | Reachable in it |
|---|---|---|---|
| MC-1: can any attempt see values of two different states? | holds | the full set | yes: any closure loads while the others commit; the four seeds of Opaque and `no_rv_check` show that both invariants catch a torn state |
| MC-2: can two commits lose an update or skew a write? | holds | the full set | yes: `skip_validation` and `no_lock_check` on the same programs violate Serializable, CommitAtWv and NoLostUpdate |
| MC-3: can an attempt end with a lock set, or with a write published it should not have? | holds | the full set | yes: a commit that meets a held lock with a lock of its own taken (`MC`, `MC_vars3`, `MC_three_vars3`); `keep_locks`, `late_abort` |
| MC-4: can a destructor inside a commit wait for that commit? | violation (STM-1) | `MC_hunt_dtor_in_commit`, `_live` | yes: the destructor's transaction stores the second variable while the first is published |
| MC-5: does a panic that crosses the publication leave locks behind? | violation (STM-2) | `MC_hunt_dtor_panic` | yes: `PanicCrosses`, two variables stored |
| MC-6: can a nested transaction keep its outer one from ever committing? | violation (STM-4) | `MC_hunt_nested`, `_live` | yes: one thread, one variable |
| MC-7: what do two engines on one variable break? | violations (STM-3) | the three `MC_hunt_engines_*` | yes: two threads, an engine each |
| MC-8: which programs terminate under a fair schedule? | update, transfer, ring and one-sided do; cross and the starved reader do not | `MC_live_*` | yes: attempts are not bounded there |
| MC-9: are the orderings the code writes enough, and would they be with the clock moved after the validation? | enough; not enough | `weak`, `weak_two`, `weak_tell`, `weak_observers`; `weak_clock_late`, `weak_clock_late_fence` | yes: eight configurations with an ordering weakened violate an invariant (`weak_needs_*`) |

## Checks of the checks

A passing invariant says something only if it can fail. Each one is run against a small
configuration with one defect planted in the model (`Seeded` in `stm_state.tla`); each has to
be violated:

| Configuration | Defect planted | Has to violate |
|---|---|---|
| `MC_seeded_no_rv_check` | a load does not compare the version with the read version | SnapshotAtRv |
| `MC_seeded_no_post_check` | a load compares only the lock bit when it looks at the word again | Opaque |
| `MC_seeded_reread_unvalidated` | a repeated load answers without a check (repaired by f691cc5) | Opaque |
| `MC_seeded_publish_first` | a commit stores the new version before it swaps the node | Opaque |
| `MC_seeded_early_clock` | a commit moves the clock before it takes its locks | Opaque |
| `MC_seeded_skip_validation` | a commit does not validate what it read and does not store | Serializable |
| `MC_seeded_commit_at_wv` | the same | CommitAtWv |
| `MC_seeded_no_lock_check` | a commit does not compare the version it locked with the one it read | NoLostUpdate |
| `MC_seeded_blind_lock` | a commit takes a lock with a store, not a compare-exchange | LockOwned |
| `MC_seeded_keep_locks` | a commit that meets a held lock keeps the locks it has (repaired by 0f88841) | LockOwned |
| `MC_seeded_keep_locks_live` | the same | Terminates |
| `MC_seeded_clock_stuck` | a commit reads the clock and does not move it | VersionsGrow |
| `MC_seeded_late_abort` | a commit validates after it has published | AbortNoTrace |
| `MC_seeded_retire_linked` | a commit retires the node before it swaps it out | LoadsLiveNode |
| `MC_seeded_retire_twice` | a commit retires the replaced node twice | RetiredOnce |
| `MC_seeded_hooks_first` | the commit hooks run before the variables are unlocked | HooksRight |
| `MC_seeded_rollback_too` | a commit does not mark the transaction committed, so its drop runs the rollback hooks | HooksRight |
| `MC_seeded_stale_rv` | a retry keeps the read version of the first attempt | AbortHasCause |
| `MC_seeded_inner_counts` | the model counts the end of a destructor's transaction as the end of the one it runs in | TypeOK |

NoSelfDeadlock and NoSelfDoom have no planted defect: the code as it is violates them
(STM-1, STM-4). TypeOK says only that the model's own fields are what their comments say.

In `weak.tla` the planted defects are weaker orderings, one operation at a time (`weak_needs_*`,
the names are those of `Names` in the module). `weak_needs_lock_or_swap` weakens two at once:
either of the two is enough. `weak_info_relaxed` weakens five others at once and nothing fails.
That is not a proof that the code could relax them: the model has no load buffering, and the
programs are small.

## Changes from the brief, made while writing the spec

- **Guards.** The brief asked for the threads that hold each retired node, and for the moment
  it is freed. Everything that would check is in one condition, which is what kovan asks of its
  user: an attempt loads a node before it is retired. So the model keeps the set of retired nodes
  (`gone`) and checks every load against it (LoadsLiveNode), and no guard is counted.
- **The clone** is part of the second look at the word, for the same reason.
- **Names instead of numbers in the history.** A node is named by the attempt that made it, so
  the dependency graph is read off the state; the search with a history cannot rename its
  versions. The liveness configurations keep no history and rename the versions to their ranks,
  which makes their graphs finite.
- **Private steps first** (`PrivateFirst`): the end of an attempt and the retire of an unlinked
  node are taken before another thread moves. The reason is given at `Private` in
  `stm_state.tla`. Liveness, traces and `MC_unreduced` do without it.
- **SnapshotAtRv and CommitAtWv** speak about version numbers only, so they check the protocol's
  own argument beside the graph's answer. CommitAtWv is not asked where the clock moves after the
  validation: there the write version no longer says where a commit stands among the others.

## Not covered

- More than two threads with more than one attempt each: only `MC_sim` and `MC_sim_inner`, in
  random walks.
- Memory orderings beyond the bounds of `weak.tla`: two threads and at most three attempts, or
  four threads that store one variable or read two; no load buffering; no nested transactions,
  destructors, engines or hooks there.
- The switches of the code that change no order: the back-off, the features `recycle` and
  `shuttle`, the `Arc` counts, the values' types (brief, 3.2).
- A destructor's transaction inside the *last* reference drop of a variable
  (`var.rs:56-66`) is modeled as a point where a destructor may run (`InKovan`); that a variable
  can go away is not.
- Destructors that kovan runs inside a load. Its documentation allows them in any call; at this
  revision a load runs none (`kovan/src/guard.rs:344-414`), and a pin runs them before the
  attempt has begun.
- STM-5 and the abort of the process when a rollback hook panics during an unwinding: by reading
  and by a test (`../repro`).
