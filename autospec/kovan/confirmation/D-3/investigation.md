# D-3: Dropping a guard from before the thread's exit ends a section started after it, under its live guard

Status: REPRODUCED. The full record is entry 3 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

Fixed in `1d063ea`. What follows is the record of how it was found and confirmed, on
`8eba37a`. `MC_hunt_guard_exit_late` holds on the code as it is;
`MC_seeded_exit_ends_section_late` and `MC_seeded_exit_ends_section_late_free` (then
`MC_hunt_guard_exit_late_free`) find the defect in the model of the code before.

## Novelty

Prior reports: the repository's 4 issues (#50, #26, #23, #12), its 49 pull requests by keyword, the regression ledger docs/REGRESSIONS.md (R1, R2, R16, R17), and the comments and tests of kovan/. Titles, bodies and the ledger were searched, not review threads. As D-2.

## Developer intent

guard.rs:76-78: a pin after the exit protects what it loads as any other does.

## Reproduction

Level 0 (public API, no source modification): `../../repro/tests/`, 20 of 20 runs on the pull
request's tree and 20 of 20 on kovan 0.2.6 (`../../repro/results/tally.txt`). Separated from D-2 in the model by invariants that look only at guards made after the exit.

## Model

MC_hunt_guard_exit_late (state, PostExitGuardActive, one thread, 66 steps), MC_hunt_guard_exit_late_free (free, NoFreeUnderPostExitGuard).
