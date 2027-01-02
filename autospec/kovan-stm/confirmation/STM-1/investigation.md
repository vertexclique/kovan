# STM-1: A destructor that starts a transaction inside another transaction's commit hangs both for good, and every transaction on the variables that commit has locked

Status: REPRODUCED. The full record is entry 1 of `../../confirmed-bugs.md`; the
machine-readable record is `issue.json` beside this file.

## How it was found

By reading the code first (`../../defect-ledger.json`), then by the model checker, which reaches it with
a counterexample.

## The code

`Stm::atomically` -> `try_atomically` (`lib.rs:115`) -> `Transaction::commit` (`transaction.rs:259`) ->
`Write::commit` (67) -> `retire_node` (79) -> kovan's `drain_free_list` (`kovan/src/guard.rs:1259`) -> the
destructor -> `atomically` again. All of it is the public API's normal path. Safeguards looked for:
a check that the thread is inside a commit (none), a bound on the retries (none).

## Novelty

The repository's issues (none mentions the STM), the pull requests that do (#30, #32, #33, #34, #41,
#52), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the repository), `CHANGELOG.md`,
the tests of the crate, and the README of the repository's own model. Nothing. Titles and bodies were
read, not review threads. NEW.

## Developer intent

A commit hook "will run *after* all locks are released" (`transaction.rs:142`). The crate's test
`tests/thread_exit.rs` runs transactions in the destructor of a thread-local, so the project counts on a
destructor being able to run one. Nothing speaks of the destructor of a stored value.

## Reproduction

Level 0, both tests of `../../repro/tests/test_bug1_destructor_in_a_commit.rs`: 20 of 20 runs here and
on 0.2.6. The second test is a program with nothing arranged. While the destructor's transaction is
retried, the test sees the commit's hook not run and another thread's transaction retried as well, and
both threads running: progress that never comes, not a slow test. Controls pass 20 of 20.

## Model

`MC_hunt_dtor_in_commit` (NoSelfDeadlock), `MC_hunt_dtor_in_commit_live` (Terminates). The recorded run
`traces/findings/blocked-1.json` takes the same path. What is left intact: `MC_rest_dtor_in_commit`. The
repair: `MC_repair_retire_last`, `_live`, `_panic`.
