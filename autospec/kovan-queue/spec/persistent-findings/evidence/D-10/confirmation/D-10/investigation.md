# D-10: Dropping a SegQueue on a thread that gets no thread ID panics and leaks what is left in it

Status: REPRODUCED. The full record is entry 10 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: SegQueue with drop, drop or destructor with pin. The hits are about
reclamation, not about this drop.

## Developer intent

The comment in the drop says that no other thread can reach the queue, so nothing needs the
protection of the guard.

## Reproduction

Level 0 (public API). Tests: `../../repro/tests/test_bug10_drop_without_an_id.rs`. Counts on
this tree and on kovan 0.2.6: `../../repro/results/tally.txt`.

## Model

Not in the model: there every thread has an ID.
