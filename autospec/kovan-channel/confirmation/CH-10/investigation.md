# CH-10: Four names used by `select!` hide the caller's own in the arms

Status: REPRODUCED. The full record is entry 10 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the code (`../../defect-ledger.json`).

## The code

The expansion of `select!` (`select.rs:77-79`).

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

Use items in a macro are not hygienic.

## Reproduction

The doc tests of `../../repro/src/lib.rs`: the compile error 20 of 20, here and on 0.2.6; the
control with the full path compiles. A body that silently means another item was not shown.

## Model

Not in the model: the expansion of a macro.
