# D-7: Rollback records above a key's latest commit are never collected

Status: REPRODUCED. The full record is entry 7 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: rollback, gc_writes, collect, memory. The changelog's entry
on `gc_writes` is about a Rollback record that let a collection drop a live version, and is fixed.

## Developer intent

storage.rs, the trait: "Remove write records with commit_ts < watermark, keeping the latest
visible version". storage.rs:220-222: "a Rollback record is no version and keeps nothing".

## Reproduction

Level 0 (public API), one thread, no timing. Runs in which the test failed
(`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `a_collection_removes_the_rollback_records_below_its_watermark` | 20 of 20 | 20 of 20 |

## Model

Not in the model: it is about memory. Found by reading.
