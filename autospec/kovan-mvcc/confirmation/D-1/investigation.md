# D-1: A panic inside commit() leaves the transaction's locks, data and registrations for good

Status: REPRODUCED. The full record is entry 1 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: panic, unwind, committed, drop, lock. Nothing found there.
The audit of the proofs' coverage, made at the same time, reports the same defect by reading as
its F-5.

## Developer intent

`tests/percolator_cleanup.rs` says that dropping a transaction without committing must clean up
its locks "so that subsequent transactions can access those keys". A panic is not mentioned
anywhere. The comment at percolator.rs:663-664 says why the registration ends after
`commit_registered`, not what happens when that call unwinds.

## Reproduction

Level 0 (public API). The first test uses an oracle that panics on demand; the others a storage
and an oracle that panic at one chosen point, before or after any one of their calls; two go
through every such point of a commit that goes through and of one that is refused, and in the last
the storage panics in the rollback of `Drop`. A thread without a kovan thread ID was tried as a
trigger with the crate's own oracle and storage: it does something else (D-11). Runs in which the
test failed (`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `a_commit_that_panicked_leaves_its_keys_usable` | 20 of 20 | 20 of 20 |
| `a_commit_that_panicked_holds_no_watermark_back` | 20 of 20 | 20 of 20 |
| `a_commit_that_panicked_after_its_commit_point_is_whole` | 20 of 20 | 20 of 20 |
| `a_panic_at_any_point_of_a_commit_leaves_nothing` | 20 of 20 | 20 of 20 |
| `a_panic_at_any_point_of_a_refused_commit_leaves_nothing` | 20 of 20 | 20 of 20 |
| `a_drop_that_panicked_holds_no_watermark_back` | 20 of 20 | 20 of 20 |

## Model

`MC_hunt_panic_commit` (NoOrphanLock) and the recorded run `traces/unwind-1.json`. `MC_fault`:
with a panic at any call, the other transactions still read only whole, committed states.
`MC_fixed_panic` holds with the suggested fix, which needs a rollback that gives a key's lock back
last (`MC_seeded_undo_lock_first`) and a `Drop` that looks for the primary's record instead of a
flag (`MC_seeded_undo_by_flag`). `MC_hunt_panic_drop` and `MC_fixed_panic_drop` are the same for a
transaction that is dropped without a commit.
