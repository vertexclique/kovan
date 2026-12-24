# D-6: A start that panics half way leaves the consumers it already started running for good

Status: REPRODUCED. The full record is entry 6 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: spawn with fail or panic, start(). No hit.

## Developer intent

The documentation of start promises a clean shutdown through the Producer. A start that
fails is not mentioned.

## Reproduction

Level 0 (public API), in child processes: one with a limit on its memory, one with every
thread ID handed out. Tests: `../../repro/tests/test_bug6_start_fails_half_way.rs`. Counts
on this tree and on kovan 0.2.6: `../../repro/results/tally.txt`.

## Model

Not in the model, which has no start.
