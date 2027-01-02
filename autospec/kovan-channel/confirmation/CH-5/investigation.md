# CH-5: A timeout made in place in a `select!` never fires

Status: REPRODUCED. The full record is entry 5 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the code (`../../defect-ledger.json`).

## The code

The expansion of `select!` (`select.rs:96`, `134-135`, `181`).

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

Macro expansion: $rx is an expression repeated at every use.

## Reproduction

Level 0: 20 of 20, here and on 0.2.6 (four evaluations for two; a timeout of 20 ms that has not
fired after 5 s). The control with the timeout made before the `select!` passes.

## Model

Not in the model: the expansion of a macro, no interleaving.
