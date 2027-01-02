# Change log of the spec

What changed between the first version of the model and the checked one, and why. The first
version was written from the code at `8eba37a` (`../modeling-brief.md`).

## Round 1 - Trace validation
- [fix] Trace.tla: the limit read from the environment (`GOAL`) was converted while it was
  empty, which TLC refuses (Trace: transfer-1)
- [fix-harness] EndFail, Nest, Destructor, Panic: the trace spec inferred these steps, which
  only the closures and the destructors know. The scenarios record them now, and `Match` checks
  them like the others (Trace: ends-1, inner-1)
- [fix-harness] Begin: the engine is recorded, so that a run with two engines has two clocks
  (Trace: engines-1)

No action of the model had to change for a trace.

## Round 1 - Model checking
- [fix-spec] Retire: a destructor's transaction and a destructor's panic were branches of the
  retire, at most one for each. They are steps of their own now (`Destructor`, `RetirePanics`),
  possible while the commit is inside a call of kovan's (`InKovan`), so that one call can run
  several destructors
- [fix-inv] SnapshotAtRv: it said only that nothing read was overwritten at or below the read
  version. It says now that nothing read is newer, too: without that half the planted
  `no_rv_check` was caught by Opaque alone
- [fix-inv] CommitAtWv: not asked in MC_info_clock_after_validation. With the clock moved after
  the validation the write version does not say where a commit stands among the others; the
  graph (Serializable) does
- [fix-spec] MC_nested_apart: a closure that starts an inner transaction on variable 3 could
  read variable 3 itself. That is STM-4 again, not what the configuration is about
- [fix-spec] the private steps of a thread (the ends of an attempt, the retire of an unlinked
  node) are taken first in the safety searches (`PrivateFirst`), which made the bounds of `MC`
  possible. `MC_unreduced` does without
- [bug] STM-1: MC_hunt_dtor_in_commit (NoSelfDeadlock), MC_hunt_dtor_in_commit_live (Terminates)
- [bug] STM-2: MC_hunt_dtor_panic (LockOwned)
- [bug] STM-3: MC_hunt_engines_update (NoLostUpdate), _snapshot (Serializable), _stuck
  (AbortHasCause)
- [bug] STM-4: MC_hunt_nested (NoSelfDoom), MC_hunt_nested_live (Terminates)

## Round 2 - Trace validation
- [fix-harness] a scenario ends when one of its transactions gives up. All traces were recorded
  again with the final harness; all validate
- [fix] tamper.py: one tampered trace was accepted, and rightly: it took the second variable
  from the write set of a commit that had failed at the first one's lock, and such a run is a
  behaviour of the model. The change is made to a commit that gets to the second lock

## Round 2 - Model checking
- no change to a step of the model. Added: MC_rest_* (what the findings leave as it should be),
  MC_unreduced, and MC_seeded_inner_counts, so that TypeOK is seen to fail too
- MC_rest_nested was still searching after five minutes with two attempts and an inner
  transaction for each of its two threads. It is smaller now: the second thread has one attempt
- [fix-inv] NoSelfDoom: not asked in MC_sim_inner. A transaction inside a closure may start one on
  the same variable there, and is undone by it, which is STM-4 one level further in

## Result
Converged in 2 rounds. Bug hunting: four findings of the model checker (STM-1 to STM-4), one of
the code reading (STM-5).
