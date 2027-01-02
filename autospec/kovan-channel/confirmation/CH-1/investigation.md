# CH-1: Async sends that race on a bounded channel can wait although it has room

Status: REPRODUCED. The full record is entry 1 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By the model checker (`../../defect-ledger.json`).

## The code

`send_async`'s `poll` -> `try_send` (`flavors/bounded.rs:333-353`), twice in one poll (`388-411`).
Safeguards looked for: a retry of the exchange, as the blocking `send` has (`229-230`): none here.

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

Bounded.rs:229-230 (the blocking send retries); try_send answers one false for two causes.

## Reproduction

Level 0, 20 of 20, here and on 0.2.6; in the first round in 17 runs. The controls (blocking sends;
async sends of one thread) pass 20 of 20.

## Model

`MC_hunt_send_async_room` violates `NoLostWakeup` (1,696 states); with the retry,
`MC_fix_send_async_room` completes (356).
