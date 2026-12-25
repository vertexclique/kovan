# D-7: What a thread retires after an exit that got a thread ID while it placed a batch without one is never freed

Status: REPRODUCED on the first form of the fix of D-5, which was never released. The full
record is entry 7 of `../../confirmed-bugs.md`; the machine-readable record is `issue.json`
beside this file.

## How it was found

By the model, brought in step with that form of the fix: a configuration that was expected to
pass (two threads, one ID, a destructor of the exit that claims an ID) violated `NoLoss`, a
counterexample of 112 states (2,338,280 states generated, 1,737,809 distinct, 1 min 38 s).
The steps were compared with the code before anything else, and the reproduction was written
from them.

## Novelty

The code was never released, so there was nothing to search. The released code has no such
state: there the exit panics first, inside a thread-local destructor, and the process ends
(D-5).

## Developer intent

`CHANGELOG.md`, 0.2.1: "a value retired in a thread-local destructor that runs after the
thread's exit is freed".

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug7_lost_after_an_exit_with_no_id.rs`, 20 of 20 runs on the first
form of the fix; its control passes 20 of 20. On kovan 0.2.6 both end with the abort
of D-5. On the code as it is both pass, 20 of 20 (`../../repro/results/tally.txt`).

## Model

`MC_seeded_exit_stays_owed` (NoLoss); `MC_hunt_exit_noid_late` holds on the code as it is.
