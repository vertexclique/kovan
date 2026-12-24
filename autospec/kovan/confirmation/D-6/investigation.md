# D-6: Once every thread ID has been handed out, a claim can panic "exceeded maximum thread count" while an ID is free

Status: REPRODUCED, with one stop added to a private copy of the crate. The full record is
entry 6 of `../../confirmed-bugs.md`; the machine-readable record is `issue.json` beside
this file.

Fixed in `a4fc2de`. What follows is the record of how it was found and confirmed, on
`8eba37a`. `MC_hunt_id_stale` holds on the code as it is; `MC_seeded_one_pass_claim` finds
the defect in the model of the code before.

## How it was found

Not by reading the code. A configuration of the model that was expected to pass (two
threads, two IDs, sections after the exit) violated `NoPanic`: a thread panicked in
`alloc_tid` with an ID released. The counterexample was checked against the code line by
line (`kovan/src/slot.rs:789-813`) before anything else: the model's steps are the code's.

## Novelty

Prior reports: the repository's issues and pull requests for "exceeded maximum thread
count", "alloc_tid", "released bitmap", "thread ID exhaustion", "TidClaim" (one hit, pull
request #25, which introduced the bitmap of released IDs); the regression ledger
`docs/REGRESSIONS.md`; the tests of `kovan/`. Nothing on a claim that panics with an ID
free. Titles, bodies and the ledger were searched, not review threads.

## Developer intent

The documentation of `alloc_tid` promises "a released one when there is one" and describes
the single pass as deliberate, for a bound on the claim's steps. It does not say what an
empty pass means once no ID is left that was never handed out.

## Reproduction

The public API was tried first, as a stress on the unmodified crate
(`../../repro/tests/test_bug6_claim_panics_with_ids_free.rs`): one run of 120 seconds on
one CPU, 1,664,271 pins, no panic. The interleaving has to fall between a load and the
`fetch_and` after it.

With one stop added there (`../../repro/gated/patch.py`), the interleaving is made on
purpose: 20 of 20 runs on the pull request's tree and 20 of 20 on kovan 0.2.6; the control
(the same stop, nobody takes the ID) passes 20 of 20 on each
(`../../repro/results/tally.txt`).

## Model

`MC_hunt_id_stale` (NoPanic).
