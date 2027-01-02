# D-5: A HopscotchMap shrink that does not fit drops its copies under every home guard: a destructor that writes to the map waits for its own thread

Status: REPRODUCED. The full record is entry 5 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report. Pull request #28 is about the cost of a shrink that fails again and again. The line is
from `4d62327` (2026-10-23), which moved it to the node helpers.

## Developer intent

`kovan-map/src/hopscotch/resize.rs:25-26`: the wait for the home guards is "bounded: a guard
holder runs its write to its end and waits for nothing".

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug5_hopscotch_destructors_under_every_guard.rs`. The test fails in 20 of
20 runs on this tree and 20 of 20 runs on kovan 0.2.6; its controls pass in 20 of 20 runs on this
tree and 20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`).

## Model

Not in the model: destructors that call back are left out of it. The failed shrink itself is
(`MC_hunt_shrink_fails`), and it gives back every guard. Source is code review.
