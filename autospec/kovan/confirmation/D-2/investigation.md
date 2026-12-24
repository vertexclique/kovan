# D-2: A guard kept in a thread-local that outlives kovan's exit no longer protects what it loads

Status: REPRODUCED. The full record is entry 2 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

Fixed in `1d063ea`. What follows is the record of how it was found and confirmed, on
`8eba37a`. `MC_hunt_guard_exit` holds on the code as it is; `MC_seeded_exit_ends_section`
and `MC_seeded_exit_ends_section_free` (then `MC_hunt_guard_exit_free`) find the defect in
the model of the code before.

## Novelty

Prior reports: the repository's 4 issues (#50, #26, #23, #12), its 49 pull requests by keyword, the regression ledger docs/REGRESSIONS.md (R1, R2, R16, R17), and the comments and tests of kovan/. Titles, bodies and the ledger were searched, not review threads. Keywords: thread-local, destructor, exit, late. R16 and R17 are about retires in thread-exit destructors, not guards.

## Developer intent

The comment at guard.rs:1827-1829 assumes a guard live at the exit was forgotten and cannot be used. The Guard documentation promises protection while a guard exists and supports pins after the exit. No text forbids keeping a guard in a thread-local, and the type allows it.

## Reproduction

Level 0 (public API, no source modification): `../../repro/tests/`, 20 of 20 runs on the pull
request's tree and 20 of 20 on kovan 0.2.6 (`../../repro/results/tally.txt`). The thread-local order is checked in every run: tests/common/mod.rs (after_exit) asserts that kovan's exit ran before the body.

## Model

MC_hunt_guard_exit (state, GuardImpliesActive), MC_hunt_guard_exit_free (free, NoFreeUnderGuard).
