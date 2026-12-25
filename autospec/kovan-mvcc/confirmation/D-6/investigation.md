# D-6: Locking again a key the transaction holds can overwrite another transaction's lock

Status: REPRODUCED. The full record is entry 6 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: try_lock, put_lock, reentrant, relock, overwrite. Nothing
found.

## Developer intent

lock_table.rs, `try_lock`: "Returns Ok(()) if successful, Err if key is already locked". The
comment "We own it. Overwrite to update info if needed" shows that a second lock by the holder is
meant to work.

## Reproduction

Level 0 (public API): two threads, round after round for five seconds, for each of the two types.
Runs in which the test failed (`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `a_lock_table_gives_a_key_to_one_transaction` | 20 of 20 | 20 of 20 |
| `a_storage_gives_a_key_to_one_transaction` | 20 of 20 | 20 of 20 |

## Model

`MC_hunt_relock` (OneHolder) and `traces/locks-1.json`. `MC_locktable`, in which no transaction
locks a key it holds, has no violation. `MC_fixed_relock` holds with the suggested fix.
