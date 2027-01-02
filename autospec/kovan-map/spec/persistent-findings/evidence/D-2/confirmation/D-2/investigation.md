# D-2: After a V::clone that panics in HashMap::get_or_insert, len and is_empty leave out an entry the map holds

Status: REPRODUCED. The full record is entry 2 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report in the repository; R13 of the ledger (pull request #41) is a clone that panics inside a
resize, another path. The proof-coverage audit of this pull request found the same defect by
reading and lists it as F-7. The code came with pull request #24 (`0f88841`, 2026-09-27, release
0.1.21).

## Developer intent

`HashMap::len`: "Returns the number of elements in the map", "exact in quiescence"
(`kovan-map/src/hashmap.rs:206-210`). The hopscotch map counts the entry before it clones the
value.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug2_len_after_a_clone_that_panics.rs`. The test fails in 20 of 20 runs on
this tree and 20 of 20 runs on kovan 0.2.6; its control passes in 20 of 20 runs on this tree and
20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`).

## Model

`spec/chained/MC_hunt_clone_panic.cfg` violates `CountExact` in 7 states
(`spec/counterexamples/chained-MC_hunt_clone_panic.txt`). `MC_fix_own_node.cfg` is the suggested
fix, with clones that panic.
