# D-8: A guard that a destructor keeps during its thread's exit leaves the thread's later guards without a reservation

Status: REPRODUCED. The full record is entry 8 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By the model, brought in step with the first form of the fixes: a configuration in which a
destructor that the exit runs may pin and keep its guard violated `SlotOwnerOnly`, an ID given
back with its slot active, a counterexample of 58 states (142,666 generated, 96,897 distinct, 7 s).
The code gave the ID back without a look at what the destructors had left, in that form of the
fixes as in 0.2.6.

## Novelty

Searched as for D-2 (the repository's issues, its pull requests by keyword, the regression
ledger, the comments and tests of `kovan/`). Nothing on a guard that is still held when the
exit gives the ID back.

## Developer intent

The comment above the release says that a destructor of the exit may pin and load, and that
the ID is released only after it for that reason. It does not consider a guard that is still
held then.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug8_guard_forgotten_in_the_exit.rs`, 20 of 20 runs on kovan 0.2.6
and 20 of 20 on the first form of the fixes; its control passes on both. On the code as it is
both pass, 20 of 20 (`../../repro/results/tally.txt`).

## Model

`MC_seeded_exit_drops_kept` (SlotOwnerOnly), `MC_seeded_exit_drops_kept_id` (IdBack),
`MC_seeded_exit_drops_kept_free` (NoFreeUnderGuard); `MC_hunt_exit_forgotten` and
`MC_hunt_exit_forgotten_free` hold on the code as it is.
