# CH-11: A receive on a timeout channel can wait for good when another receiver takes the message

Status: REPRODUCED. The full record is entry 11 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By the model checker (`../../defect-ledger.json`).

## The code

`Clock::wait` (`flavors/clock.rs:145-166`), `is_disconnected` (`133-135`); `recv_async`'s `poll`
(`flavors/bounded.rs:726-743`); `select!` (`select.rs:162`, `179-190`).

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

The due word is loaded once for each question, and due() answers None both for never and for taken.

## Reproduction

Level 0: `recv` 20 of 20 (round 46 to 5,964), `recv_async` 20 of 20 (511 to 24,670), `select!` 20 of
20 (632 to 111,088); on 0.2.6 the same but `select!` 19 of 20 (once not met within 1,000,000
rounds). The control with one receiver passes.

## Model

Found by a configuration expected to pass (an `after` with a receiver that waits and one that
tries). `clock_hunt_taken_recv` (265 states), `_async` (338) and `_select` (568) violate
`NoLostWakeup`; with one load for the three answers, the `clock_fix_taken_*` complete (315; 369;
708).
