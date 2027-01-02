# D-11: A HopscotchMap lookup may miss a present key after a compute reused the slot the key moved out of

Status: REPRODUCED, with one stop added to a private copy of the crate, under Miri. The full
record is entry 11 of `../../confirmed-bugs.md`; the machine-readable record is `issue.json`
beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12) and its 50 pull requests (#1 to #54),
titles and bodies; the regression ledger `docs/REGRESSIONS.md` (R1 to R24); `CHANGELOG.md`; the
commit subjects; the comments and tests of `kovan-map`. Review threads were not searched. No
report. The claim is from pull request #24 (`0f88841`), the reservation from #25 (`37adc87`,
2026-09-28, release 0.1.22).

## Developer intent

The comment of the lookup states what it relies on (`kovan-map/src/hopscotch/table.rs:594-599`):
"A scan that found the old slot empty (or reused) acquired that store, so this re-read sees the
advanced stamp".

## Reproduction

Level 3 (one stop added to a private copy of the crate, `../../repro/gated/patch.py`), under Miri.
The counts of every tree and control are at the end of `../../repro/results/tally.txt` and in the
entry. Through the public API of the unmodified crate the interleaving was not met.

## Model

Not in the model, which is sequentially consistent. Source is code review.
