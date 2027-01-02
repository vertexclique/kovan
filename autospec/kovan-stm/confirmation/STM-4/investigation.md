# STM-4: A transaction whose closure runs another transaction on a variable it reads never commits, and repeats the inner one for good

Status: REPRODUCED. The full record is entry 4 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the code first (`../../defect-ledger.json`), then by the model checker, which reaches it with
a counterexample.

## The code

`atomically` -> the closure -> `atomically`. Safeguards looked for: a check that a transaction is under
way on this thread (none).

## Novelty

The repository's issues (none mentions the STM), the pull requests that do (#30, #32, #33, #34, #41,
#52), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the repository), `CHANGELOG.md`,
the tests of the crate, and the README of the repository's own model. Nothing. Titles and bodies were
read, not review threads. NEW.

## Developer intent

None found: "nest" does not occur in `kovan-stm/`.

## Reproduction

Level 0, `../../repro/tests/test_bug4_transaction_in_a_closure.rs`: 20 of 20, here and on 0.2.6. One
thread; the inner transaction commits at every attempt while the outer one never does, over more than
a million attempts. The control, an inner transaction on another variable, passes 20 of 20.

## Model

`MC_hunt_nested` (NoSelfDoom), `MC_hunt_nested_live` (Terminates). The recorded run
`traces/findings/undone-1.json` takes the same path. What is left intact: `MC_rest_nested`,
`MC_nested_apart`.
