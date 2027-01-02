# D-2: After an event handler panics, publish never returns once the ring is full

Status: REPRODUCED. The full record is entry 2 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: handler, consumer, panic, JoinHandle. The nearest is entry R11 of the
regression ledger (pull request #41): a panic in the closure of publish. That one is fixed;
a panic in a handler is another path and is reported in none of them. The proof-coverage
audit made beside this check has it as F-3, from a small search and by reading, without a
run of the code.

## Developer intent

The documentation of publish explains at length why a claimed sequence must be published
even when the closure panics. Nothing says what a handler may do.

## Reproduction

Level 0 (public API), with a handler that panics on purpose, so without any timing. The
enabling condition stays true: the test waits 3 seconds, then measures 3 more, in which the
publisher used the processor and no call returned. A second test, with room in the ring,
shows that neither publish nor the drop reports the panic. Tests:
`../../repro/tests/test_bug2_handler_panic.rs`. Counts on this tree and on kovan 0.2.6:
`../../repro/results/tally.txt`.

## Model

`DR_hunt_handler_panic` (`NoDeadGate`), `DR_hunt_live_handler_panic` (`AllDone`); with a
publish that panics instead of waiting once a consumer has ended,
`DR_fixed_handler_panic_stop`, `_stop_multi` (with the fix of D-4), `_stop_chain` and
`DR_live_fixed_handler_panic_stop` hold. With a gate that leaves an ended consumer out,
`DR_fixed_handler_panic` holds for one producer; for many it needs the fix of D-11 beside it
(`DR_hunt_skip_dead_alone`, `DR_fixed_handler_panic_multi`), a consumer behind the ended one
has to end too (`DR_hunt_live_skip_dead_chain`), and it is not safe where only the last
consumer of a chain gates (`DR_hunt_skip_dead_last_gate`).
