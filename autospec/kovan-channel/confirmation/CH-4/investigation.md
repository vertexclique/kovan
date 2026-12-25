# CH-4: An awaited timeout or tick wakes only the waker of its first poll

Status: REPRODUCED. The full record is entry 4 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By the model checker (`../../defect-ledger.json`).

## The code

`recv_async`'s `poll` on a clock channel (`flavors/bounded.rs:709-711`, `732-737`) -> the timer
installed with `clock!`. Safeguards looked for: a comparison of the waker (none).

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

Scheduled holds the due time and not the waker.

## Reproduction

Level 0, a timer installed: 20 of 20, here and on 0.2.6. The control with one waker passes.

## Model

`clock_hunt_new_waker` violates `NoLostWakeup` (156 states); with the waker remembered,
`clock_fix_new_waker` completes (186).
