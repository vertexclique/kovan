# D-11: With many producers and no gating sequence, two producers are given the same slot at once

Status: REPRODUCED. The full record is entry 11 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: gating, two or many producers, same slot, no consumer, ring buffer. Entry
R10 of the regression ledger (sizes that are not powers of two) is about another
disagreement on slots; it is fixed.

## Developer intent

"SAFETY: We have claimed the sequence, so we have exclusive access to this slot."
(Producer::publish).

## Reproduction

Level 0 (public API of the raw ring): once with one claim held, then with two producers at
full speed, then with events that own memory in a child process; and under Miri as a data
race (`../../repro/results/miri.txt`). Tests:
`../../repro/tests/test_bug11_two_producers_one_slot.rs`. Counts on this tree and on kovan
0.2.6: `../../repro/results/tally.txt`.

## Model

`DR_hunt_no_gate` (`NoSlotRace`), found when the suggested fixes of the other findings were
checked together (`DR_hunt_skip_dead_alone`); with a wait for the slot's last turn
`DR_fixed_no_gate` and `DR_fixed_handler_panic_multi` hold.
