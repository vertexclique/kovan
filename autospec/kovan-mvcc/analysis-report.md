# Analysis report: kovan-mvcc at db65b61

Phase 1 (code analysis) of the Specular run on this crate. The handoff is `modeling-brief.md`;
this file is the audit trail.

## Scope

All library code of `kovan-mvcc`. The maps it is built on (`kovan_map::HopscotchMap`) and the
reclamation core (`kovan`) are taken at their documented contracts; what was read of them is
listed below. Category B (concurrent), with the shape of a two-phase commit protocol.

`kovan-mvcc/src` and `kovan-map/src` are identical in this tree and in kovan 0.2.6
(`diff -r` prints nothing), so every defect of this crate's code named here predates pull request
#53. The reproductions are run on both trees all the same, since the core crate differs.

## What was read

| File | Lines | Read |
|------|-------|------|
| `kovan-mvcc/src/percolator.rs` | 908 | all |
| `kovan-mvcc/src/storage.rs` | 250 | all |
| `kovan-mvcc/src/lock_table.rs` | 125 | all |
| `kovan-mvcc/src/error.rs` | 93 | all |
| `kovan-mvcc/src/timestamp_oracle.rs` | 76 | all |
| `kovan-mvcc/src/lib.rs` | 56 | all |
| `kovan-mvcc/src/backoff.rs` | 54 | all |
| `kovan-mvcc/tests/*.rs` | 2,647 | all (20 files) |
| `kovan-map/src/hopscotch.rs` | 575 | the contract (1-22), `get`, `home_of`, `count_in`, `unlink_held`, `insert_impl` |
| `kovan-map/src/hopscotch/table.rs` | 740 | the home guard, `home_guard_unless`, `lookup`, `find`, `replace_held` |
| `kovan-map/src/hopscotch/iter.rs` | 389 | the contract of a walk (20-36) |
| `kovan-map/src/hopscotch/conditional.rs` | 385 | the documents of `remove_if`, `replace_if` |

Not read: `kovan-mvcc/tests/wasm/` (12 single-threaded copies of tests read), the rest of
`kovan-map`, `kovan-mvcc`'s modules in `proofs/tla/mvcc` (its README was read, for the history).

## Bug archaeology

- Commits touching `kovan-mvcc`: 16; touching `kovan-mvcc/src`: 11, all subjects read. Read in
  depth: 28947be (six defects found by the repository's own model: a read that gave up answered
  "no value", validation blinded by a Rollback record, `gc_writes` and `gc_data` that kept the
  wrong version, the watermark at begin, the order of unregistering) and e92ed06 (the in-flight
  registry). The flag that makes `Drop` skip the rollback is set first since the commit that
  introduced it (7d0c6fe); 94c92c6 made the rollback touch only keys the transaction holds.
- The project's ledger of past defects (`docs/REGRESSIONS.md` of the main worktree): two entries
  on this crate, R3 (registering again) and R15 (memory of a new store), both fixed.
- GitHub: 4 issues in all (#50, #26, #23, #12), none on this crate's correctness. 54 pull request
  numbers; the texts of #7, #9, #13, #16, #19, #21, #22, #32, #34, #41 and #52 were searched for
  each defect below. None reports any of them. Review threads were not read.
- The README of the repository's model states what it leaves out; of the defects below it names
  the loose ends "`LockTable` unused", "`primary_key` never read" and "`min_active_ts_bounded` not
  modeled", without a defect.

## Findings

Eleven entries, in the order of the brief's ledger. Each was checked for a compensating mechanism
before it was recorded. D-11 was added later, while D-1 was being reproduced.

- **D-1** (panic inside `commit`): `Drop` is the only cleanup and is switched off at 661. No lock
  has a lifetime; `read` and `prewrite` never look at the holder's state. `rollback` tests for the
  transaction's own locks (883-885), but the only callers that can find one are the two failure
  paths inside `commit_registered`. The mutex is released by the unwind (`parking_lot` does not
  poison), so other Serializable commits go on. The second part, a panic in the rollback that `Drop`
  runs for a transaction nobody committed, leaves the registration only; it was found later, when
  the suggested fix was put into the model.
- **D-2** (panic inside `begin`): the entry is keyed by a random ID that nobody else learns, so an
  embedder cannot remove it either.
- **D-3** (validation and weaker levels): the write-write check does not help, since the validator
  only read the key. The lock of the committing writer is visible to the validator and is not
  looked at. When the writer's record is there before the validation, it is detected, which is
  what the crate's tests cover.
- **D-4** (watermark and pinned horizon): while the in-flight writer's own transaction is still
  active, its `start_ts` bounds the watermark, and nothing is lost at `m - 1`; the gap opens when
  `commit` unregisters it (665) and closes at `mark_txn_applied`.
- **D-5** (empty commit): in external-apply mode the embedder calls `mark_txn_applied` anyway; the
  entry is lost in the standalone mode, where the document says `commit` removes it.
- **D-6** (relock): `Txn` never locks a key twice (its keys are distinct and `commit` consumes
  it), so only users of `LockTable` or `Storage` can meet it.
- **D-7** (Rollback records): nothing in this crate needs them. A `Txn` is consumed by `commit`, so
  the "resurrection" they guard against (889) cannot happen. They also refuse older writers of the
  key that conflict with no commit (`RollbackRecord`, 786-792): an extra abort, by design.
- **D-8** (bounded watermark): the purpose of the method is to give up on old transactions. The
  defect is that such a transaction is not told: it reads "no value".
- **D-9** (keys never forgotten): keeping the latest version is the documented behavior; that a
  deleted key keeps two map entries, two mutexed maps and a record for good is not.
- **D-10** (documents): three sentences that the code beside them contradicts.
- **D-11** (no thread ID left): found by running a first version of D-1's reproduction, which took
  the missing thread ID for a trigger of D-1. It is not: a transaction with a map of its own (its
  buffer, its read set) pins again when that map is dropped while unwinding, so the process ends
  before anything is left behind. One without such a map leaves its registration, as in D-1.
  `begin` pins before the `Txn` exists, so its panic can be caught and leaves nothing.

## Checked and judged sound

- **Snapshot reads.** `commit_ts` is taken after every lock is held and each record is written
  before its lock goes. A reader at `ts` that finds no lock at or before `ts` therefore meets, for
  every commit at or below `ts`, a record already written.
- **Under weak memory** the same argument needs happens-before from a writer's lock to a reader
  with a greater timestamp. It goes through the oracle: each timestamp is a `SeqCst`
  read-modify-write of one counter (`timestamp_oracle.rs:43`), so a smaller timestamp's call
  happens before a greater one's. A reader that misses a lock because it was removed acquires the
  removal (`hopscotch/table.rs:583`, `625`: `Acquire`; `:286` and `hopscotch.rs:300`: `Release`),
  so it sees the record, and the key's entry in the outer map, written before it. An oracle of
  another kind must give the same order.
- **First committer wins.** Locks are taken before the check, and the check looks at the latest
  record of either kind, so of two overlapping writers of a key the later one fails.
- **No deadlock.** Locks are taken in key order and never waited for; the mutex is taken with all
  locks held and no lock is taken under it.
- **Serializable among Serializable.** Validation, `commit_ts` and every record are inside the
  mutex, so read-write transactions are serial in the order of `commit_ts`; a read-only one reads
  a prefix, at its `start_ts`.
- **The watermark at begin.** A transaction the walk misses registered after the walk began, and
  its `start_ts` is above the bound loaded before the walk.
- **A collection beside a prewrite.** A prewrite that passed its check is above every commit of the
  key, so its data is never below the version `gc_data` keeps.
- **`safe_read_ts`.** A writer not seen by the walk registered after it, so its `commit_ts` is
  above the reader's timestamp. The epoch of `min_ts` is not needed with today's map, whose walks
  meet every entry present throughout; it costs two loads.
- **A failed prewrite** leaves no lock, no data and no Rollback record.
- **ReadCommitted writers** are checked against `start_ts`, not against what they read: such a
  transaction cannot overwrite a value newer than its start even if it read that value. Stricter
  than the level needs; it costs aborts, not correctness.

## What the crate takes from the core's contract

Every map operation pins inside and drops its guard before it returns; the crate keeps no guard,
so kovan D-2 and D-3 (guards that outlive a thread's exit) cannot come from it. After a caught
`pin` panic, kovan D-1 leaves later pins of that thread without a reservation: every map operation
of this crate on that thread then loads unprotected. Removals retire map entries, so kovan D-4, D-5
and D-6 reach a thread that only runs transactions. A `Txn` can be committed or dropped on a
thread that never pinned: with no thread ID left its first map operation panics, and the drop of
its own maps panics again while unwinding, which ends the process (D-11).
