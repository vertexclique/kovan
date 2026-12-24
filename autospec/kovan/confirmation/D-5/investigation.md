# D-5: A thread that retired a value while every thread ID was in use aborts the process when it exits

Status: REPRODUCED. The full record is entry 5 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

Fixed in `1d063ea`. What follows is the record of how it was found and confirmed, on
`8eba37a`. `MC_hunt_exit_exhaustion` holds on the code as it is;
`MC_seeded_exit_claim_panics` finds the defect in the model of the code before.

## Novelty

Prior reports: the repository's 4 issues (#50, #26, #23, #12), its 49 pull requests by keyword, the regression ledger docs/REGRESSIONS.md (R1, R2, R16, R17), and the comments and tests of kovan/. Titles, bodies and the ledger were searched, not review threads. Keywords: abort, panicked on drop, exit. Nothing found.

## Developer intent

guard.rs:1817-1820: the exit claims an ID so that the batch is not dropped unfreed; exhaustion is not considered there. Everywhere else exhaustion is a panic the caller can catch.

## Reproduction

Level 0 (public API, no source modification): `../../repro/tests/`, 20 of 20 runs on the pull
request's tree and 20 of 20 on kovan 0.2.6 (`../../repro/results/tally.txt`). Run in a child process, since the consequence is the end of the process; the child prints that the retire's panic was caught before its thread ends.

## Model

MC_hunt_exit_exhaustion (NoAbort). MC_hunt_guard_exhaustion_free with NoAbort enabled reaches the same abort from the state of D-1.
