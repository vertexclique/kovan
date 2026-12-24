# D-9: A key once written is never forgotten

Status: REPRODUCED. The full record is entry 9 of `../../confirmed-bugs.md`; the machine-readable
record is `issue.json` beside this file.

## Novelty

Searched: the repository's 4 issues (#50, #26, #23, #12), the texts of pull requests #7, #9, #13,
#16, #19, #21, #22, #32, #34, #41 and #52, CHANGELOG.md, the regression ledger
docs/REGRESSIONS.md, the README of proofs/tla/mvcc, the comments and tests of kovan-mvcc/. Review
threads were not searched. Keywords: delete, tombstone, forget, leak, memory. Nothing found.

## Developer intent

storage.rs, the trait, keeps "the latest visible version", which covers the record of a live key.
That a deleted key keeps its record, its map entries and its mutexes is said nowhere.

## Reproduction

Level 0 (public API), one thread, no timing; the bytes are counted by a global allocator. Runs in
which the test failed (`../../repro/results/tally.txt`):

| Test | This tree | kovan 0.2.6 |
|---|---|---|
| `a_deleted_key_is_forgotten_once_collected` | 20 of 20 | 20 of 20 |

## Model

Not in the model: it is about memory. Found by reading.
