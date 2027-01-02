# D-8: A transaction min_active_ts_bounded leaves out reads "no value" instead of an error

Status: REPRODUCED. The full record is entry 8 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: max_age, bounded, too old, watermark. Nothing found.

## Developer intent

percolator.rs:53-61 says what the bound is for (a long query must not block collection), not what
the query reads afterwards. `read` is documented to answer `None` "when it holds none there".

## Reproduction

Level 0 (public API), one thread, no timing. Runs in which the test failed
(`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `a_transaction_past_the_age_reads_its_snapshot_or_an_error` | 20 of 20 | 20 of 20 |

## Model

`MC_hunt_max_age` (SnapshotRead) and `traces/aged-1.json`.
