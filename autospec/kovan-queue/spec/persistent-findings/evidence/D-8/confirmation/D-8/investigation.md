# D-8: A size above half the address space makes a ring, or an array queue, without slots

Status: REPRODUCED. The full record is entry 8 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: next_power_of_two, overflow, usize::MAX, capacity 0, size of 0. Entry R10 of
the regression ledger is about sizes that are not powers of two; it is fixed and does not
touch this.

## Developer intent

"rounded up to a power of two (at least one)" (buffer_size). A build with overflow checks
panics.

## Reproduction

Level 0 (public API); the write outside the ring in a child process, which ends by a signal.
Tests: `../../repro/tests/test_bug8_huge_sizes.rs`. Counts on this tree and on kovan 0.2.6:
`../../repro/results/tally.txt`.

## Model

Not in the model.
