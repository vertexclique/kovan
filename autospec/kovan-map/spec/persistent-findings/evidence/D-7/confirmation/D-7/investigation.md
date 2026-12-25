# D-7: A pin() that panics in a clear or a resize leaves the map's latch taken for good

Status: REPRODUCED. The full record is entry 7 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report. R13 of the ledger (pull request #41) is of the same class: a latch released by a line a
panic skips. The proof-coverage audit of this pull request lists the destructors that pin (F-8),
not this. The code came with pull request #24 (`0f88841`, 2026-09-27, release 0.1.21).

## Developer intent

Both resizes have an unwind guard (`Undo`) for a clone that panics; the pin stands before it is
made.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug7_latch_kept_after_a_caught_id_panic.rs`. The test fails in 20 of 20
runs on this tree and 20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`). The control
is in the same test: with an ID free the same calls return.

## Model

Not in the model: a pin always succeeds there. Source is code review.
