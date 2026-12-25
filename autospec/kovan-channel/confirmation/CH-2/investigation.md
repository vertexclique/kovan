# CH-2: A send on a rendezvous channel can stay parked after a receiver took its value

Status: REPRODUCED. The full record is entry 2 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By the model checker (`../../defect-ledger.json`).

## The code

`send` -> `wait_taken` (`flavors/bounded.rs:244-257`); `send_async` -> `poll_taken` (`359-375`);
`try_recv` (`509-521`) -> `WaitList::notify_one` (`waitlist.rs:287-336`). Safeguards looked for: a
pass-on by a waiter woken for another's value (none: it has nothing to pass on), a wake of every
waiter (only at the last receiver's drop).

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

The wait is for taken > ticket, a condition of one sender; notify_one wakes one entry, the oldest it
saw (waitlist.rs:287-336), and the argument for its early stop (292-297) needs an event that any
waiter can take.

## Reproduction

Level 0 with threads held at chosen points, and under a scheduler that searches the interleavings
(two sends, three sends, two `send_async`, a sender of two beside one): 20 of 20 each, here and on
0.2.6. Threads left to run freely for 120 s (13,424,922 rounds): not met. The controls (sends that
wait in the order of their values; the sends of one sender) pass.

## Model

`MC_hunt_rendezvous_ack` (208,717 states), `_async` (19,944) and `_turns` (209,541) violate
`NoLostWakeup`; with a wake of every waiter the three `MC_fix_rendezvous_*` complete (204,236;
18,916; 286,856). `MC_hunt_rendezvous_swap`, the count before the slot, still violates it (466,619).
