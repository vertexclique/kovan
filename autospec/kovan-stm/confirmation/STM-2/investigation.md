# STM-2: A panic inside a commit leaves variables locked for good, with part of the transaction published

Status: REPRODUCED. The full record is entry 2 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the code first (`../../defect-ledger.json`), then by the model checker, which reaches it with
a counterexample.

## The code

`atomically` -> `try_atomically` -> `Transaction::commit` -> `Write::commit` -> `retire_node`
(`transaction.rs:79`). Without `std`: `free_batch_list` calls the destructor with no catch
(`kovan/src/reclaim.rs:344-347`). With `std`: `enqueue_due` asks for the thread's ID
(`kovan/src/guard.rs:1252`), and the claim panics when none is left. Safeguards looked for: an unwind
guard around the loop (none).

## Novelty

The repository's issues (none mentions the STM), the pull requests that do (#30, #32, #33, #34, #41,
#52), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the repository), `CHANGELOG.md`,
the tests of the crate, and the README of the repository's own model. Nothing. Titles and bodies were
read, not review threads. NEW.

## Developer intent

A panic of the closure is meant to be survived (no lock is held there, and the transaction's drop runs
the rollback hooks). kovan's comment on builds without `std`: "panicking destructors will leak remaining
nodes" (`kovan/src/reclaim.rs:337`); it does not think of the caller. The proof-coverage audit of this
pull request names the first way among what no model covers (G12), by reading.

## Reproduction

Level 0. The first way in a private copy whose manifest leaves the feature out
(`../../repro/std_free/run.sh`; no source line changes), the second on the crate as it is
(`../../repro/tests/test_bug2_panic_crosses_a_commit.rs`): 20 of 20 each, here and on 0.2.6. Controls
pass 20 of 20.

## Model

`MC_hunt_dtor_panic` (LockOwned). The recorded run `traces/findings/panics-1.json` takes the same path.
What is left intact: `MC_rest_dtor_panic`. The repair: `MC_repair_retire_last_panic`.
