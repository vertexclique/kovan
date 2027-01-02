# D-5: A commit with nothing buffered keeps the transaction in the in-flight registry

Status: REPRODUCED. The full record is entry 5 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: in-flight, empty, read-only, register, unregister. Nothing
found.

## Developer intent

percolator.rs:221-224: "kovan unregisters it when its effects are durably visible (at `commit`
standalone, or via `mark_txn_applied` in external-apply mode)". `tests/safe_read_watermark.rs` has
the failed commit, not the empty one.

## Reproduction

Level 0 (public API), one thread, no timing. Runs in which the test failed
(`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `an_empty_commit_leaves_the_in_flight_registry` | 20 of 20 | 20 of 20 |

## Model

`MC_hunt_empty_commit` (NoOrphanInflight) and `traces/levels-1.json`. `MC_fixed_empty_commit`
holds with the suggested fix.
