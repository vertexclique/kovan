# CH-6: A `break` or `continue` in a `select!` arm does not act on the caller's loop

Status: REPRODUCED. The full record is entry 6 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the code (`../../defect-ledger.json`).

## The code

The expansion of `select!` (`select.rs:45-56`, `93-197`).

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

Macro expansion: the body sits inside loop { ... break $body; }.

## Reproduction

Level 0: 20 of 20, here and on 0.2.6. The control with a labelled `break` passes.

## Model

Not in the model: the expansion of a macro, no interleaving.
