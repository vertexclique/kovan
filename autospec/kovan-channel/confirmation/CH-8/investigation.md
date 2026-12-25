# CH-8: A bounded channel keeps queued values after its last receiver, until its last sender goes

Status: REPRODUCED. The full record is entry 8 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By the model checker (`../../defect-ledger.json`).

## The code

`Receiver`'s drop (`flavors/bounded.rs:122-135`). The unbounded flavor drains there
(`flavors/unbounded.rs:153-164`).

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

Unbounded.rs:153-164 drains; docs/REGRESSIONS.md R12: both flavors of a structure share one
contract.

## Reproduction

Level 0: 20 of 20, here and on 0.2.6. The control on the unbounded flavor passes. No documentation
promises the drain for the bounded flavor.

## Model

`MC_hunt_kept_values` violates `NothingKept` (411 states); with the drain, `MC_fix_kept_values`
completes (915).
