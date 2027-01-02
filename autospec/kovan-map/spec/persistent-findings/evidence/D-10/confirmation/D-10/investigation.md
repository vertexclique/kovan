# D-10: A HopscotchMap insert waits for the closure of a compute of another home

Status: REPRODUCED. The full record is entry 10 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report. The displacement is from pull request #24 (`0f88841`), the reservation from #25
(`37adc87`, 2026-09-28, release 0.1.22).

## Developer intent

`HopscotchMap::compute`: "A slow `f` stalls every writer of that home (and a resize) until it
returns" (`kovan-map/src/hopscotch/conditional.rs:180-184`). An insert of another home is not
named.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug10_insert_waits_for_a_compute_of_another_home.rs`. The test fails in 20
of 20 runs on this tree and 20 of 20 runs on kovan 0.2.6; its controls pass in 20 of 20 runs on
this tree and 20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`).

## Model

`spec/hopscotch/MC_hunt_reserved.cfg` reaches the wait in 21 states (`NoWaitForReserved`); in the
`_live` configurations `WritersReturn` fails with the compute still at its closure.
`MC_fix_reserved.cfg` and `MC_fix_reserved_wide_live.cfg` are the suggested fix.
