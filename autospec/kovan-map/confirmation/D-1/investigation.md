# D-1: HashMap::get_or_insert clones the value of the node it linked while its guard may not protect that node

Status: REPRODUCED. The full record is entry 1 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report. The code came with pull request #24 (`0f88841`, 2026-09-27, release 0.1.21).

## Developer intent

The comment at the clone (`kovan-map/src/hashmap.rs:396-397`) states the intent: "this call
allocated and linked it under `guard`, which keeps it from being freed". The guard's own
documentation promises that for a node loaded through it, not for one the thread allocated.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug1_get_or_insert_reads_a_freed_node.rs`. The test fails in 20 of 20 runs
on this tree and 20 of 20 runs on kovan 0.2.6; its control passes in 20 of 20 runs on this tree
and 20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`).

## Model

`spec/chained/MC_hunt_own_node.cfg` violates `NoUnprotectedRead` in 29 states
(`spec/counterexamples/chained-MC_hunt_own_node.txt`). The control `MC_hunt_own_node_still.cfg`,
the same calls with a retire that advances no epoch, has no error. `MC_fix_own_node.cfg` is the
suggested fix.
