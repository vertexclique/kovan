# CH-3: A pending receive that is polled with another waker can lose its wakeup

Status: REPRODUCED. The full record is entry 3 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By the model checker (`../../defect-ledger.json`).

## The code

`recv_async`'s and `send_async`'s `poll` -> `AsyncWait::begin_poll`, `AsyncWait::register`
(`waitlist.rs:442-454`). Safeguards looked for: a look at the signal after the waker is stored
(none); the caller's recheck (it finds the value only when no other receiver took it).

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

Begin_poll looks at the signal before register stores the waker, and nothing looks after.

## Reproduction

Level 0, three threads in a loop: 20 of 20, here and on 0.2.6, in round 18 to 82. Under a scheduler:
20 of 20. The controls with one waker pass. The same code serves a pending send, which was read and
not run.

## Model

`MC_hunt_new_waker` violates `NoLostWakeup` (7,259 states); with the look after the store,
`MC_fix_new_waker` completes (9,938).
