# STM-5: A commit hook that panics drops the hooks after it, although the transaction has committed

Status: REPRODUCED. The full record is entry 5 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the code (`../../defect-ledger.json`).

## The code

`atomically` -> `Transaction::commit` (`transaction.rs:365-367`). Safeguards looked for: a catch or a
guard around the hooks (none).

## Novelty

The repository's issues (none mentions the STM), the pull requests that do (#30, #32, #33, #34, #41,
#52), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the repository), `CHANGELOG.md`,
the tests of the crate, and the README of the repository's own model. Nothing. Titles and bodies were
read, not review threads. NEW.

## Developer intent

`on_commit`: "Schedule a side-effect (I/O) to run ONLY if the transaction commits successfully"
(`transaction.rs:140`). Nothing on a hook that panics.

## Reproduction

Level 0, `../../repro/tests/test_bug5_hook_that_panics.rs`: 20 of 20, here and on 0.2.6. The control,
hooks that do not panic, passes 20 of 20.

## Model

Not in the model: found by reading.
