# Bug Report - kovan-stm

What the model checker found, in short. The full record of each defect, with its reproduction
in the real crate, is `../confirmed-bugs.md`.

## Summary

- Scenarios tested: 6 (`../modeling-brief.md`, section 2)
- Bugs found: 4 (a fifth, STM-5, was found by reading and is not in the model)
- Configurations run: 67 (`RESULTS.txt`)

## Bug 1: A destructor's transaction waits for the commit it runs in

- Scenario: 3, user code that runs while a commit holds its locks
- Invariant violated: NoSelfDeadlock; Terminates
- Config: `MC_hunt_dtor_in_commit.cfg`, `MC_hunt_dtor_in_commit_live.cfg`
- Counterexample: 13 states (`counterexamples/MC_hunt_dtor_in_commit.txt`); 19 states with a
  cycle back to state 13 (`counterexamples/MC_hunt_dtor_in_commit_live.txt`)

### Trace Summary

One thread stores variables 1 and 2. Its commit locks both, moves the clock, swaps the node of
variable 1 and retires the old one. Inside that retire a destructor starts a transaction, which
loads variable 2 and meets the lock of its own thread. In the second trace it does so at every
attempt, and so does another thread's transaction on the same variables.

### Root Cause

The retire comes before the unlock, inside the loop that publishes the write set.

### Affected Code

`kovan-stm/src/transaction.rs:67-83`, `357-359`; the retry without a bound,
`kovan-stm/src/lib.rs:124-179`.

### Recommendation

Publish and unlock every variable first, retire afterwards. `MC_repair_retire_last`,
`MC_repair_retire_last_live` and `MC_repair_retire_last_panic` check that order: nothing is violated.

## Bug 2: A panic that leaves a retire leaves locks behind

- Scenario: 3
- Invariant violated: LockOwned
- Config: `MC_hunt_dtor_panic.cfg`
- Counterexample: 11 states (`counterexamples/MC_hunt_dtor_panic.txt`)

### Trace Summary

A commit of variables 1 and 2 has swapped variable 1 and retires the old node; a panic leaves the
retire. The attempt is over, variable 1 has its new node, and both lock bits are set with nobody
to clear them.

### Root Cause

Nothing in the publication runs when a panic passes.

### Affected Code

`kovan-stm/src/transaction.rs:67-83`, `357-359`.

### Recommendation

That of bug 1.

## Bug 3: Two engines on one variable

- Scenario: 5
- Invariant violated: NoLostUpdate; Serializable; AbortHasCause
- Config: `MC_hunt_engines_update.cfg`, `MC_hunt_engines_snapshot.cfg`, `MC_hunt_engines_stuck.cfg`
- Counterexample: 31, 29 and 15 states (`counterexamples/`)

### Trace Summary

Update: an attempt of engine 1 has read version 1 of a variable; a transaction of engine 2 commits
and stores version 1 again, from its own clock; the first attempt sees no change and overwrites it.
Snapshot: engine 2's clock has moved, so its attempt accepts a version that engine 1 stored after
that attempt began, and commits with one variable from before and one from after. Stuck: engine 2's
clock is behind a version of engine 1, so its load refuses the variable with nobody else running.

### Root Cause

A version is a number of one engine's clock and is compared with the clock of another.

### Affected Code

`kovan-stm/src/transaction.rs:195`, `301`, `343`; `kovan-stm/src/var.rs:24-33` (no engine recorded).

### Recommendation

One clock for the process, or the engine recorded in the variable, or a sentence in the
documentation. `../confirmed-bugs.md`, entry 3, compares them; `../repro/engines/` has the first
two as patches.

## Bug 4: A transaction inside a closure undoes the one it runs in

- Scenario: 4
- Invariant violated: NoSelfDoom; Terminates
- Config: `MC_hunt_nested.cfg`, `MC_hunt_nested_live.cfg`
- Counterexample: 16 states (`counterexamples/MC_hunt_nested.txt`); 51 states with a cycle back
  to state 30 (`counterexamples/MC_hunt_nested_live.txt`)

### Trace Summary

One thread alone. Its closure starts a transaction that stores variable 1, and that one commits. The
outer attempt then loads variable 1, finds a version above its read version and starts again, which
runs the inner transaction again.

### Root Cause

`try_atomically` does not know that the thread is inside a transaction.

### Affected Code

`kovan-stm/src/lib.rs:115-180`.

### Recommendation

Documentation, a check, or joining the outer transaction: `../confirmed-bugs.md`, entry 4.

## Not Reproduced

Scenarios whose configurations found nothing. States are distinct states, search complete unless
the row says otherwise.

| Scenario | Config | States Explored | Result |
|---|---|---|---|
| 1, 2, 6. What an attempt sees; commits against commits; aborts and hooks | `MC` | 1,177,960 | no violation |
| | `MC_two_each` | 833,438 | no violation |
| | `MC_three` | 1,368,053 | no violation |
| | `MC_vars3` | 319,854 | no violation |
| | `MC_unreduced` | 376,306 | no violation |
| | `MC_three_vars3` | 331,523 | no violation |
| | `MC_reread` | 1,299,231 | no violation |
| | `MC_swallow` | 1,330,952 | no violation |
| | `MC_sim` | 1,063,603 states in 757 walks | no violation; random walks, not a complete search |
| 1, 2, with the orderings of the code | `weak` | 8,445 | no violation |
| | `weak_two` | 621,581 | no violation |
| | `weak_tell` | 1,372 | no violation |
| | `weak_observers` | 126,480 | no violation |
| 3. Beside STM-1 and STM-2 | `MC_rest_dtor_in_commit` | 223,256 | no other invariant violated |
| | `MC_rest_dtor_panic` | 850,688 | no other invariant violated |
| 4. Beside STM-4 | `MC_rest_nested` | 843,244 | no other invariant violated |
| | `MC_nested_apart` | 2,746,013 | no violation |
| | `MC_sim_inner` | 434,762 states in 271 walks | no other invariant violated; random walks, not a complete search |
| 5. Beside STM-3 | `MC_rest_engines` | 675,304 | what does not depend on the clock holds |
| 6. Progress | `MC_live_update` | 5,397 | every thread commits |
| | `MC_live_transfer` | 814 | every thread commits |
| | `MC_live_ring` | 39,993 | every thread commits |
| | `MC_live_onesided` | 340 | every thread commits |

`MC_live_cross` and `MC_live_starved_reader` violate Terminates as expected: they are the limits of
the progress guarantee (`../analysis-report.md`, "Progress"), not defects.

## Spec fixes made on the way

`changelog.md` has them. No violation was explained away: the ones that were not findings were two
invariants that said too little or were asked where they do not apply, and one configuration that
allowed what STM-4 is about.
