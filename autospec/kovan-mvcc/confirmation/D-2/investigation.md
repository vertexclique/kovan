# D-2: A panic of the oracle inside begin() leaves a registration nobody owns

Status: REPRODUCED. The full record is entry 2 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: panic, begin, register, watermark. R3 of the ledger is about
the same registry and another defect.

## Developer intent

The comment at percolator.rs:424-425 says why the registration comes first. `unregister` is
documented as called "on commit, rollback, or drop", and here there is nothing to drop yet.

## Reproduction

Level 0 (public API): the oracle panics once, in `begin()`. Runs in which the test failed
(`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `a_begin_that_panicked_leaves_no_registration` | 20 of 20 | 20 of 20 |

## Model

`MC_hunt_panic_begin` (NoOrphanActive) and `traces/unwind-1.json`. `MC_fixed_panic` holds with the
suggested fix.
