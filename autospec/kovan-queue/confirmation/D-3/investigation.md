# D-3: A publish that panics for want of a thread ID loses its claimed slot

Status: REPRODUCED. The full record is entry 3 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: claim, sequence, publish with panic, thread ID, thread count. Pull requests
#29, #32 and #40 are about retires on threads without an ID, not about the disruptor.

## Developer intent

"the consumers read every sequence in order, so one claimed and never published would stop
them" (documentation of publish).

## Reproduction

Level 0 (public API). The IDs are handed out by threads that keep a guard past their exit,
which kovan documents to keep the ID. Tests:
`../../repro/tests/test_bug3_lost_claim_one_producer.rs`,
`../../repro/tests/test_bug3_lost_claim_many_producers.rs`. Counts on this tree and on kovan
0.2.6: `../../repro/results/tally.txt`.

## Model

`DR_hunt_claim_panic_single` (`OnlyPublished`), `DR_hunt_claim_panic_multi` (`AlertStops`),
`DR_hunt_live_claim_panic` (`AllDone`); with the list loaded first `DR_fixed_claim_panic_*`
hold.
