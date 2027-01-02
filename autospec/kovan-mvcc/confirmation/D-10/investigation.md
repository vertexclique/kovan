# D-10: Three sentences of the documents say what the code does not do

Status: REPRODUCED. The full record is entry 10 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. The three sentences were compared with the code beside them; the
history of the lines was read with `git log -S`.

## Developer intent

The code is what is meant in all three: the comment inside `safe_read_ts` (348-355) argues for it.

## Reproduction

The first sentence by a test (level 0); the other two by reading the lines. Runs in which the test
failed (`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `mark_txn_applied_does_nothing_unless_external_apply` | 20 of 20 | 20 of 20 |

## Model

Not in the model.
