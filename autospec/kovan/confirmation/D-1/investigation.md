# D-1: After a pin() that panicked because every thread ID was in use, later guards on that thread protect nothing

Status: REPRODUCED. The full record is entry 1 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

Fixed in `1d063ea`. What follows is the record of how it was found and confirmed, on
`8eba37a`. `MC_hunt_guard_exhaustion` and `MC_hunt_guard_exhaustion_free` hold on the code
as it is; `MC_seeded_pin_count_kept` and `MC_seeded_pin_count_kept_free` find the defect in
the model of the code before.

## Novelty

Prior reports: the repository's 4 issues (#50, #26, #23, #12), its 49 pull requests by keyword, the regression ledger docs/REGRESSIONS.md (R1, R2, R16, R17), and the comments and tests of kovan/. Titles, bodies and the ledger were searched, not review threads. Keywords: pin count, panic, thread count, exhaust. Nothing found on a pin count left raised by a panic.

## Developer intent

slot.rs:804-805 says the claim is written so that its panic can be caught and the counter stays valid; guard.rs:46-49 says a slot is active while a guard exists. The defect is real under the documented contract.

## Reproduction

Level 0 (public API, no source modification): `../../repro/tests/`, 20 of 20 runs on the pull
request's tree and 20 of 20 on kovan 0.2.6 (`../../repro/results/tally.txt`). The first version of the test passed for the wrong reason: the 65,534 guards it leaks to hand out every ID hold reservations at the epoch they pinned at, which cover every value born at that epoch, so no such value could be freed at all. tests/common/mod.rs now advances the epoch after the IDs are handed out, the tests make their values after that, and control_with_every_id_handed_out.rs shows a thread with an ID is protected under the same conditions.

## Model

MC_hunt_guard_exhaustion (state, GuardImpliesActive), MC_hunt_guard_exhaustion_free (free, NoFreeUnderGuard).
