# D-4: A HopscotchMap claim that loses drops its key and value under the home guard: a destructor that writes to the map waits for its own thread

Status: REPRODUCED. The full record is entry 4 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report. Pull request #25 and entries R2, R22 and R23 of the ledger are about destructors that call
kovan itself. The code came with pull request #24 (`0f88841`, 2026-09-27, release 0.1.21).

## Developer intent

`kovan-map/src/hopscotch.rs:250-251` states the rule the lock order rests on: "a guard holder
never waits for anything". `insert_if_absent` documents that the losing call "drops its own key
and value, once", not where.

## Reproduction

Level 0 (public API, no source modification):
`../../repro/tests/test_bug4_losing_claim_drops_its_value_under_the_home_guard.rs`. The test fails
in 20 of 20 runs on this tree and 20 of 20 runs on kovan 0.2.6; its controls pass in 20 of 20 runs
on this tree and 20 of 20 runs on kovan 0.2.6 (`../../repro/results/tally.txt`).

## Model

Not in the model: destructors that call back are left out of it. Source is code review.
