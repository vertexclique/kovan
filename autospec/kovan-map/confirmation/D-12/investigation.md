# D-12: A map asked for more than 2^63 buckets is made with 64

Status: REPRODUCED. The full record is entry 12 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report. In the code since `26983de` (2025-11-29).

## Developer intent

`HashMap::with_capacity`: "Creates a new empty hash map with at least `capacity` buckets".

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug12_capacity_that_wraps_to_nothing.rs`. The test fails in 20 of 20 runs
on this tree and 20 of 20 runs on kovan 0.2.6; its controls pass in 20 of 20 runs on this tree and
20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`).

## Model

Not in the model: capacities are small numbers there. Source is code review.
