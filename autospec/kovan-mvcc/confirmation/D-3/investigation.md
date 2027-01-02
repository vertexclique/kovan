# D-3: A Serializable commit misses a weaker-level commit whose record comes after its validation

Status: REPRODUCED. The full record is entry 3 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: serializable, ssi, isolation, mixed, skew. R15 of the ledger
is about a Rollback record that hid a commit from the same validation, and is fixed.

## Developer intent

The level is documented as "SI + detection of serialization anomalies (write skew prevention)",
with no word on the other transactions' levels. The crate's own tests expect the writes of
default-level transactions to be detected (tests/isolation_levels.rs:457-478, :511-531;
tests/model_findings.rs:56-81). The property is the one of Adya, Liskov and O'Neil for mixed
levels, so it asks nothing of the weaker transaction's own reads.

## Reproduction

The first two tests control when the oracle's answer arrives, through the public trait, one for
each window; the third uses the crate's own oracle and storage and holds nothing back: ten seconds
of rounds in each run. Runs in which the test failed (`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `serializable_transactions_have_a_serial_order` | 20 of 20 | 20 of 20 |
| `a_commit_between_the_validation_and_its_timestamp_is_seen` | 20 of 20 | 20 of 20 |
| `serializable_transactions_have_a_serial_order_under_load` | 20 of 20 | 20 of 20 |

## Model

`MC_hunt_mixed` (SerialOrder) and `traces/late-1.json`. `MC_ser`, all Serializable, holds.
`MC_fixed_mixed` and `MC_fixed_ser` hold with the suggested fix, which needs no mutex.
