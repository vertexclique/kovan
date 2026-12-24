# D-4: After a flush() that panicked because every thread ID was in use, later flushes on that thread do nothing

Status: REPRODUCED. The full record is entry 4 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

Fixed in `1d063ea`. What follows is the record of how it was found and confirmed, on
`8eba37a`. It is in the model since: `MC_noid` and `MC_noid_late` hold on the code as it is,
`MC_seeded_retire_claim_panics` and `MC_seeded_flush_claim_panics` find the defect in the
model of the code before.

## Novelty

Prior reports: the repository's 4 issues (#50, #26, #23, #12), its 49 pull requests by keyword, the regression ledger docs/REGRESSIONS.md (R1, R2, R16, R17), and the comments and tests of kovan/. Titles, bodies and the ledger were searched, not review threads. Keywords: flush, in_reclaim, panic. Nothing found.

## Developer intent

The flush documentation says a returned flush leaves the thread holding no retired value; the comment at guard.rs:1768-1772 expects a thread with a batch and no ID to claim one.

## Reproduction

Level 0 (public API, no source modification): `../../repro/tests/`, 20 of 20 runs on the pull
request's tree and 20 of 20 on kovan 0.2.6 (`../../repro/results/tally.txt`). Needs an ID to become available again before the last flush, which the test arranges by ending a thread that holds one.

## Model

Not in the model: in_reclaim is left out of it. Source is code review.
