# STM-3: A variable used by transactions of two Stm engines loses stores, shows torn states, or keeps a lone transaction from ever committing

Status: REPRODUCED. The full record is entry 3 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the code first (`../../defect-ledger.json`), then by the model checker, which reaches it with
a counterexample.

## The code

`Stm::new` (public, `lib.rs:40`), the global `STM` (`lib.rs:189`), `TVar::new` (public, `var.rs:81`), then
`atomically` on either engine. Safeguards looked for: an engine's identity in the variable or in the
transaction (none), a debug assertion (none).

## Novelty

The repository's issues (none mentions the STM), the pull requests that do (#30, #32, #33, #34, #41,
#52), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the repository), `CHANGELOG.md`,
the tests of the crate, and the README of the repository's own model. Nothing. Titles and bodies were
read, not review threads. NEW.

## Developer intent

`Stm::tvar`: "Create a new transactional variable managed by this STM" (`lib.rs:182`), and it is
`TVar::new`. `TVar`: "Concurrent access is safe and managed by the STM" (`var.rs:71`). The crate's tests
use a variable with one engine only. The proof-coverage audit of this pull request lists the torn read
as F-6, by reading.

## Reproduction

Level 0, four tests of `../../repro/tests/test_bug3_two_engines.rs`: 20 of 20 each, here and on 0.2.6.
None depends on timing. The control with one engine passes 20 of 20. Two fixes were tried on a private copy
(`../../repro/engines/results.txt`): with one clock for the process the four tests pass, with a check they end
with its message.

## Model

`MC_hunt_engines_update` (NoLostUpdate), `MC_hunt_engines_snapshot` (Serializable),
`MC_hunt_engines_stuck` (AbortHasCause). The recorded run `traces/findings/engines-1.json` takes the
third path. What is left intact: `MC_rest_engines`.
