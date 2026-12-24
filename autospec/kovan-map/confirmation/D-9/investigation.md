# D-9: A resize asked for late replaces a table that has grown since by a smaller one

Status: REPRODUCED. The full record is entry 9 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched.
PARTIALLY KNOWN. Pull request #28 ("The threshold bounds the ask, not the copy") and
`proofs/tla/hopscotch/README.md` record a shrink asked for late as something the search reaches
while the properties hold. A grow that shrinks the table is not recorded anywhere.

## Developer intent

`HashMap::with_capacity_and_hasher`: "The map grows when its load factor exceeds 0.75 and shrinks
when it falls below 0.25" (`kovan-map/src/hashmap.rs:181-182`).

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug9_late_grow_shrinks_the_table.rs`. The tests fail in 20 of 20 runs on
this tree and 20 of 20 runs on kovan 0.2.6; its control passes in 20 of 20 runs on this tree and
20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`).

## Model

`ResizeDirection` fails in `spec/chained/MC_hunt_stale_resize.cfg` and
`spec/hopscotch/MC_hunt_stale_resize.cfg`, 45 states each. The two `MC_fix_stale_resize.cfg` are
the suggested fix.
