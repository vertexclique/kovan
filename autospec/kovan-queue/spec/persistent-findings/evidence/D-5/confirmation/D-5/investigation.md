# D-5: With the blocking wait strategy, a consumer that waits for another consumer sleeps on with its event ready

Status: REPRODUCED. The full record is entry 5 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: BlockingWait, blocking strategy, dependent. Pull request #47 mentions the
strategy for another reason (a reservation held while it slept).

## Developer intent

"Coordination barrier for tracking dependencies." The strategy is handed the ring's
sequencer too and does not use it (`_cursor`).

## Reproduction

Level 0 (public API). A first version did not reproduce: the consumer in front had nothing
to do and was done before the one behind looked again. The enabling condition stays true: no
event is handled for 3 seconds, and a signal by hand lets the pipeline finish. Tests:
`../../repro/tests/test_bug5_consumer_behind_consumer_blocking.rs`. Counts on this tree and
on kovan 0.2.6: `../../repro/results/tally.txt`.

## Model

`DR_hunt_chain_block` (`NoLostWakeup`), `DR_hunt_live_chain_block` (`AllDone`); with the
suggested wait `DR_fixed_chain_block` and `DR_live_fixed_chain` hold.
