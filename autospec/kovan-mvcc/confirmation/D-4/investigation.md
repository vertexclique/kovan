# D-4: With external apply, a collection at gc_watermark() removes the version a pinned reader needs

Status: REPRODUCED. The full record is entry 4 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: external apply, safe_read_ts, horizon, watermark, gc. Nothing
found.

## Developer intent

`gc_watermark`: "no active transaction reads below it, nor any that begins after". `safe_read_ts`:
"returning a consistent snapshot just before it". Together they promise what is broken; neither
mentions the other.

## Reproduction

Level 0 (public API), one thread, no timing. Runs in which the test failed
(`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `a_collection_keeps_the_version_at_a_pinned_horizon` | 20 of 20 | 20 of 20 |

## Model

`MC_hunt_horizon` (HorizonKept) and `traces/pinned-1.json`. The model's `Fixed "D-4"` (the writer
stays registered until it is marked) was read as not enough and is not a suggested fix.
