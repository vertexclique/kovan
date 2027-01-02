# CH-9: A thread without a thread ID that panics in a channel call leaves the channel full, or its end untold

Status: REPRODUCED. The full record is entry 9 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the code (`../../defect-ledger.json`).

## The code

`send` (`flavors/bounded.rs:207-218`), `send_async` (`333-348`), the unbounded `send`
(`flavors/unbounded.rs:201`), `WaitList::notify_all` (`waitlist.rs:381-385`) -> `kovan::pin()`.

## Novelty

The repository's issues and pull requests (titles, bodies, comments and reviews, not the review
threads on lines of code), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
repository), `CHANGELOG.md`, the tests of the crate, and the READMEs of the repository's own
models (`proofs/tla/channel`, `proofs/tla/waitslots`). Nothing. NEW.

## What the code says

Len, sent and the flags are changed before the pin.

## Reproduction

Level 0, with every thread ID taken: 20 of 20, here and on 0.2.6. The controls (the unbounded
flavor; a thread that has an ID) pass.

## Model

Not in the model: sequential, a panic.
