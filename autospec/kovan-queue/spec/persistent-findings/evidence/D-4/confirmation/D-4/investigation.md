# D-4: With the many-producer sequencer, an alerted consumer never stops behind a sequence that is never published

Status: REPRODUCED. The full record is entry 4 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues and 50 pull requests (titles and bodies),
`docs/REGRESSIONS.md`, `CHANGELOG.md`, the comments and tests of `kovan-queue/`; not review
threads. Terms: alert, shutdown, drop with claimed, unpublished. Entry R5 of the regression
ledger (a consumer that stopped with events left) is why after_alert exists; it is the
opposite failure and is fixed.

## Developer intent

The comment of after_alert: "the events published before the alert, if any is left, else the
alert". The documentation of get_cursor: "highest published sequence".

## Reproduction

Level 0 (public API of the raw ring). The enabling condition stays true: 3 seconds of
waiting, then 3 more, in which the consumer used the processor. Tests:
`../../repro/tests/test_bug4_claim_given_up.rs`. Counts on this tree and on kovan 0.2.6:
`../../repro/results/tally.txt`.

## Model

`DR_hunt_alert_multi` (`AlertStops`), `DR_hunt_live_alert` (`AllDone`); with the suggested
answer `DR_fixed_alert_multi` holds.
