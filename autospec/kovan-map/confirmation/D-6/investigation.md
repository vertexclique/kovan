# D-6: A clear or a resize of HashMap runs destructors while it holds the latch: one that clears the map waits for its own thread

Status: REPRODUCED. The full record is entry 6 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report. Pull request #10 ("reentrant clears") changed only `kovan/src/guard.rs`. The two lines
came with pull request #24 (`0f88841`, 2026-09-27, release 0.1.21).

## Developer intent

No comment explains the order of the two lines. The latch is documented as held "until after it
publishes the new table" (`kovan-map/src/hashmap.rs:112-113`), which does not need it during the
guard's drop.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug6_chained_clear_from_a_destructor.rs`. The test fails in 20 of 20 runs
on this tree and 20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`). The control is in
the same test: without the destructor's clear the same calls return.

## Model

Not in the model: destructors that call back are left out of it. Source is code review.
