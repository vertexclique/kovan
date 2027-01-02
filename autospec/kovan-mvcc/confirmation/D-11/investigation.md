# D-11: A transaction that ends on a thread without a kovan thread ID ends the process, or stays registered for good

Status: REPRODUCED. The full record is entry 11 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: thread count, thread id, exhaust, abort, panic. The core's
own check has the exhaustion (kovan D-1, D-4, D-5, D-6), the map's check a latch left taken by it;
neither has the drop of a map.

## Developer intent

The claim of a thread ID is written so that its panic can be caught (the comment at
kovan/src/slot.rs:804-805), and the limit is documented (kovan/src/lib.rs:15). What a structure
does when its own drop cannot pin is said nowhere.

## Reproduction

Level 0 (public API), each case in a process of its own. Found when a first version of D-1's
reproduction ended the test process instead of failing. Runs in which the test failed
(`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `a_commit_on_a_thread_without_an_id_does_not_end_the_process` | 20 of 20 | 20 of 20 |
| `a_drop_on_a_thread_without_an_id_does_not_end_the_process` | 20 of 20 | 20 of 20 |
| `a_reader_that_ends_on_a_thread_without_an_id_is_unregistered` | 20 of 20 | 20 of 20 |

## Model

Not in the model: it has neither thread IDs nor a process that ends.
