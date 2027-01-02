# D-8: The 33rd key of one hash makes HopscotchMap double its table without end

Status: REPRODUCED. The full record is entry 8 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched.
PARTIALLY KNOWN. Pull request #24 states it under "Known limits": "HopscotchMap cannot hold more
than 32 keys that share one full hash; the table keeps doubling. With a seeded hasher this needs a
deliberate collision attack." The crate's documentation does not mention it, and the default
hasher is not seeded at random (`FixedState`). In the code since `26983de` (2025-11-29).

## Developer intent

`HopscotchMap::insert` documents no limit on keys of one hash.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug8_equal_hashes_grow_the_table_without_end.rs`. The test fails in 20 of
20 runs on this tree and 20 of 20 runs on kovan 0.2.6; its control passes in 20 of 20 runs on this
tree and 20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`).

## Model

`spec/hopscotch/MC_hunt_equal_hashes_live.cfg`: `Termination` fails, the table doubles to the
largest size the model has (`spec/counterexamples/hopscotch-MC_hunt_equal_hashes_live.txt`).
