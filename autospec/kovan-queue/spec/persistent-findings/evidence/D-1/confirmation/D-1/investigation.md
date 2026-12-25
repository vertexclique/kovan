# D-1: ArrayQueue::is_full answers yes for a queue that was not full at any moment of the call

Status: REPRODUCED. The full record is entry 1 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: is_full. No hit in issues, pull requests, the ledger or the changelog. The
proof-coverage audit made beside this check has the same defect as F-2, from a small search
and without a run of the code.

## Developer intent

The comment in is_full says when a queue is full ("Full when tail is exactly one lap ahead
of head"), not why two loads at two moments may be compared. is_empty has the order that is
right for its question. No test asks is_full beside another thread.

## Reproduction

Level 0 (public API), twice: every interleaving of the question with a pop and a push of one
other thread, driven by shuttle through the feature of the crate (8 of 55 answer yes, the
same in every run), and a stress of 200 million calls beside a real thread. The thread that
changes the queue is the only one that does, so the tests know that the queue is never full.
The mirror question is_empty is right in all schedules, and so is that of SegQueue. Tests:
`../../repro/shuttle/tests/test_bug1_every_schedule.rs`,
`../../repro/tests/test_bug1_is_full.rs`. Counts on this tree and on kovan 0.2.6:
`../../repro/results/tally.txt`.

## Model

`AQ_hunt_is_full` (`IsFullTruthful`); with the suggested order `AQ_fixed_is_full` holds.
