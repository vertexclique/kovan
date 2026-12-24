# D-9: With many producers, a consumer of the blocking wait strategy uses a whole processor while an event is written

Status: REPRODUCED. The full record is entry 9 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: spin with block or CPU, blocking strategy. No hit.

## Developer intent

"Uses a lock and condition variable. Lowest CPU usage."

## Reproduction

Level 0 (public API), as processor time of the consumer thread, beside the same run with one
producer. Tests: `../../repro/tests/test_bug9_blocking_strategy_spins.rs`. Counts on this
tree and on kovan 0.2.6: `../../repro/results/tally.txt`.

## Model

`DR_hunt_block_spins` (`BlockingSleeps`); with a wait for the published sequence
`DR_fixed_block_sleeps` and `DR_live_fixed_sleeps` hold.
