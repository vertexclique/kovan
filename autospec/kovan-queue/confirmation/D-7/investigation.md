# D-7: A wait strategy written in safe code can make a handler read an event while it is written

Status: REPRODUCED. The full record is entry 7 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: WaitStrategy, wait strategy. No hit on its soundness.

## Developer intent

"SAFETY: The barrier guarantees that the sequence is available for reading." (run). The
trait has no safety section.

## Reproduction

Level 0 (public API, `#![forbid(unsafe_code)]`), as counts of torn events, and under Miri as
a data race (`../../repro/results/miri.txt`). Tests:
`../../repro/tests/test_bug7_safe_wait_strategy.rs`. Counts on this tree and on kovan 0.2.6:
`../../repro/results/tally.txt`.

## Model

`DR_hunt_over_answer` (`NoSlotRace`), and `DR_hunt_over_answer_chain` for many producers
with a consumer behind another one, which was not tried on the code; with the answer cut at
the dependent sequencer's cursor `DR_fixed_over_answer` and `DR_fixed_over_answer_chain`
hold. A strategy that publishes through the sequencer it is handed is not in the model and
was not tried.
