# D-13: During HopscotchMap::clear a walk yields a key that get no longer finds

Status: REPRODUCED. The full record is entry 13 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report in the repository. The proof-coverage audit of this pull request found the same defect by
reading and lists it as F-4. The code came with pull request #24 (`0f88841`, 2026-09-27, release
0.1.21).

## Developer intent

`HopscotchMap::iter`: "an entry the walk finds in a slot is one a lookup finds too"
(`kovan-map/src/hopscotch/iter.rs:32-34`).

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug13_walk_finds_what_a_lookup_no_longer_does.rs`. The test fails in 20 of
20 runs on this tree and 20 of 20 runs on kovan 0.2.6; its control passes in 20 of 20 runs on this
tree and 20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`).

## Model

`spec/hopscotch/MC_hunt_clear_walk.cfg` violates `WalkValues` in 18 states
(`spec/counterexamples/hopscotch-MC_hunt_clear_walk.txt`). `MC_fix_clear.cfg` and
`MC_fix_clear_wide.cfg` are the suggested fix.
