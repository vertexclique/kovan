# Without the mutexes: what this check says about the planned commit and version lists

Pull request #54 is to replace both kinds of mutex in this crate: the one a Serializable commit
holds (`percolator.rs:688-737`), and the one behind every key's records and values
(`storage.rs:93, 96`). The sketches are section 3.3 of the plan for kovan-channel and kovan-mvcc
without `std`. This page is about the sketches. Nothing of it is in the crate, and no code of it
was run; "holds" and "is violated" are answers of the model (`spec/mvcc_txn.tla`, the actions `Nx*`
and the switches `next`, `age`, `no_rb`, `undo_first`, `any_newer`), within its bounds: three
transactions, two keys, one collection. Results: `spec/RESULTS.txt`.

## 1. The findings, and the code the mutexes guard

| Finding | Where | Guarded by | What the new code does with it | Its test (`repro/tests/`) |
|---|---|---|---|---|
| D-3, a Serializable commit misses a weaker-level one | validation and commit timestamp, 688-718 | the commit mutex, which the weaker level does not take | the planned validation is its fix | `test_bug3_*`, three tests |
| D-7, Rollback records are never collected | `gc_writes`, `storage.rs:215-227` | the mutex of a key's records | has to remove them, or none is written any more (section 4) | `test_bug7_*` |
| D-9, a deleted key is never forgotten | `storage.rs:142-155, 184-197, 215-245` | both mutexes of a key, and the two maps that lead to them | a decision: see section 4 | `test_bug9_*` |
| D-1, a panic in a commit leaves everything | 660-667, 900-908 | nothing, but it is the same function | the new commit calls the storage at more places, and can panic at each of them while it holds locks. Its fix needs a rollback that gives a key's lock back last, as section 4 does, and a `Drop` that looks for the primary's record instead of a flag (`confirmed-bugs.md`, entry 1) | `test_bug1_*`, six tests |
| D-5, an empty commit stays in flight | 670-672 | nothing, same function | - | `test_bug5_*` |
| D-11, a commit on a thread without a thread ID ends the process | the drop of the transaction's maps | nothing, same function | - | `test_bug11_*` |
| D-4, D-8, a collection removes what a reader still needs | the watermark, 393-398 and 62-77 | nothing: the collection does what it is told | the cut of a list gets the same watermarks | `test_bug4_*`, `test_bug8_*` |

D-2 (`begin`), D-6 (the map of locks) and D-10 (documents) are in code neither sketch touches. One
link: both sketches rest on a lock having one holder, and D-6 breaks that for a program that locks a
key twice through the public API. A transaction locks each of its keys once.

These tests fail today and have to pass with the new code. `tests/acceptance.rs` holds five more,
which pass today and have to go on passing: a key read and written back; of two transactions that
read what the other writes one commits; the same when they also write a common key; a transaction
that `min_active_ts_bounded` leaves out is still refused when what it read is no longer current; and
snapshots that stay while two threads collect the same keys.

## 2. What the new commit has to keep

Every invariant of the model that is about transactions. None of them needs another wording for the
new order of steps: they speak of the primary's record, not of who has taken a `commit_ts`.

| Invariant | In words | A mistake in the new commit that breaks it |
|---|---|---|
| `SerialOrder` | committed Serializable transactions have a serial order, with writers at any level | the look before `commit_ts` (`MC_seeded_next_looks_early`; it takes three transactions to see); a key's records before its lock (`MC_seeded_next_records_first`); a younger transaction's lock passed over (`MC_seeded_next_passes_younger`) |
| `SerialAtCommit` | a Serializable writer read what is current at its `commit_ts` | the same three |
| `FirstCommitterWins`, `NoLostUpdate` | two commits of a key do not overlap | the write check before the locks are held |
| `SnapshotRead`, `NoDirtyRead` | a read answers the latest commit at its timestamp | a record written after its lock is gone |
| `PrimaryDecides`, `AllOrNothing`, `HalfCommitLocked` | the primary's record is the commit; a failed transaction leaves no record (one that panicked is there in full or not at all, once D-1 is fixed); a key whose record is missing is still locked | the validation after the primary's record |
| `LockHeld`, `NoOrphan` | a lock stays its holder's until it gives it back; nothing is left of a transaction that is over | a path out of the validation without the rollback |
| `WatermarkSound`, `HorizonSettled` | no watermark passes a running transaction; no horizon passes a commit that is not applied | the end of the registration before the last record |
| `OneCommits` | of transactions that all write, one commits, when nobody's backoff runs out | section 3 |
| no deadlock, `Ends` | every transaction comes to its end | a wait from younger to older (`MC_seeded_next_waits_older`) |

## 3. The sketch of the commit

**What holds.** Its safety, but for point 4 below: `MC_next_ser` (3,287,780 states),
`MC_next_mixed`, `MC_next_steps`, beside a panic (`MC_next_fault`), a collection at `gc_watermark`
(`MC_next_gc`, in which no backoff runs out) and external apply (`MC_next_external`). Its waits: no
two transactions wait for each other, and each ends, although no backoff runs out (`MC_next_waits`,
`MC_next_live`). D-3 is confirmed on the real code (`confirmed-bugs.md`, entry 3); with writers at
any level the new commit does not have it, so its fix and the end of the mutex are one change. D-3
has two windows, and the sketch closes both: the timestamp before the looks closes the one between
the validation and the timestamp, the look at the lock the one between a writer's timestamp and its
record.

**What it gets wrong.**

1. *It forgets the transaction's own lock.* The sketch knows three kinds of lock on a key that was
   read: one whose transaction began after my `commit_ts`, a younger one, an older one. A key that
   was read and written back is locked by the transaction itself, which is none of the three; taken
   for "older, fail at once" every Serializable read-and-write-back fails, alone in the store
   (`MC_seeded_next_own_lock`). An own lock (the same `txn_id`) is passed over. Its key was checked
   for newer commits in prewrite.
2. *"One commits, as today" is not so when the two also write a common key.* O is older, Y is
   younger. O writes `x` and `y`; Y reads `x` and writes `y`. Y holds `y`. O locks `x` and is refused
   `y` at once, since prewrite never waits. Before O gives `x` back, Y looks at `x`: locked by an older
   transaction, so Y fails at once too. Nobody commits (`MC_next_tangled`,
   `spec/counterexamples/MC_next_tangled.txt`). Today Y commits, because its validation looks at
   records only; the crate's commit always lets one of them through (`MC_one_commits`, the same
   programs, three transactions). Both can meet again when they retry. Without a common key the
   claim holds (`MC_next_one_commits`).

   Two half measures do not repair it. With the rule of age in prewrite as well (an older
   transaction waits for a younger one's lock), O waits for Y, Y fails and leaves a Rollback record on
   `y`, and that record refuses O (`MvccError::RollbackRecord`): nobody commits
   (`MC_next_tangled_age`). Without Rollback records and with prewrite as it is, the first
   counterexample stays (`MC_next_tangled_no_rb`). Both together repair it: one of three always
   commits (`MC_next_tangled_both`), and still no two wait for each other, at any mix of levels
   (`MC_next_age_waits`).

   So there are two ways, and the operator has to choose: accept that all of several conflicting
   transactions can fail (a caller of a Serializable commit has to be ready to retry anyway), and say
   so in the documents; or the rule of age in prewrite and no Rollback records, where the price is that a
   write-write conflict which answers `LockConflict` at once today waits for the backoff first.
3. *The rule of age is needed, as the sketch says.* Of the two simpler forms, one fails the commit
   on any foreign lock on a key that was read (the fix D-3's entry suggests): two transactions that
   read what the other writes can then both fail (`MC_seeded_next_no_age`). The other waits for any:
   the same two then wait for each other until a backoff runs out (`MC_seeded_next_waits_older`).

4. *The look that ends at `commit_ts` can miss a commit that a collection has removed.* The sketch
   looks at "the latest commit at or before `commit_ts`"; the crate looks at the latest of all. At
   `gc_watermark` both find what they have to, since the watermark stays below a transaction that is
   still committing. `min_active_ts_bounded` leaves out a transaction older than its bound (D-8). A
   collection there, made between the transaction's `commit_ts` and its look (while it waits at a
   lock, say), removes the commit between its `start_ts` and its `commit_ts` once there is a later
   one. The look finds nothing, and two transactions that each read what the other writes both
   commit: write skew between two Serializable transactions (`MC_next_max_age`,
   `spec/counterexamples/MC_next_max_age.txt`). The crate refuses that transaction
   (`MC_max_age_ser`), and so does the new commit when any commit above `start_ts` refuses it, as
   today (`MC_next_max_age_any`). That costs a refusal when a writer that began after `commit_ts`
   has committed before the look; there is then a commit behind every such refusal, so it takes
   nothing from "one commits".

What the model does not say: how often the new commit refuses where today's does not, and how long
the waits are. A commit that waits in its validation holds its own locks for that long, so readers
and writers of its keys wait with it.

**With every change of this page**, that is the own lock passed over, the rule of age in prewrite,
no Rollback records, a key's lock given back last and any commit above `start_ts` refusing, all of
the invariants above hold: three Serializable transactions (`MC_next_all_ser`), writers at any level
(`MC_next_all_mixed`), beside a collection and external apply (`MC_next_all_gc`, in which no backoff
runs out, and `MC_next_all_external`); of three rivals one commits and no two wait for each other
(`MC_next_all_commits`). With the suggested fixes of D-1 (its fix B) and D-2 on top, a panic at any
one call leaves nothing behind and disturbs nobody (`MC_next_all_fault`).

## 4. The version lists

**The contract.** The model takes each call of the `Storage` as one step, except `gc_data`, which is
two (it finds the commit to keep in the records, then cuts the values). So the proof that a list owes
is that each call is linearizable: `put_write`, `get_latest_write`, `get_latest_commit`, `put_data`,
`get_data`, `delete_data`, `gc_writes`, and the cut of `gc_data`. The invariants that rest on it are
`SnapshotRead`, `DataPresent` (a record's value is there), `KeptAbove` (a collection keeps the latest
commit at or below its watermark and all above it), `HalfCommitLocked` and `NoOrphanData`.

**No insert in the middle is needed.** The sketch wants one because `rollback` gives a key's lock
back first and writes its Rollback record after that, so that a newer commit can be there already.
The model shows both halves of that: today the data and the Rollback record are written without the
lock (`MC_next_other_writer`), and the record can come below a newer commit (`MC_next_middle`). With
the order turned round, value, Rollback record, then the lock, a key's lists have one writer at a
time, the holder of the lock, and whatever it adds is newer than all that is there (`HolderWrites`,
`AddsNewest`: `MC_next_lists`, 2,869,046 states; with writers at any level and no Rollback
records, `MC_next_lists_mixed`). Then the crate itself needs a push at the head, the removal of the
own head (`delete_data`), and the collection's cut of the tail; nothing else changes the list. One
addition when D-1 is fixed by finishing the commit in `Drop` (its fix B): a panic between a key's
record and the removal of its lock makes `Drop` write that record a second time
(`MC_next_all_fault`). Today's tree replaces the equal entry. The list has to do the same with its
head, or `Drop` has to look before it writes. The public `put_write` and `put_data` still take any
order from a program that calls them, so they need an answer for that case, but not a fast one. Not
tried in code.

**Rollback records.** Nothing in the crate needs them: a `Txn` is consumed by `commit` and cannot
come back with its old `start_ts`. Without them every invariant holds, with today's commit
(`MC_fixed_no_rollback_records`) and with the planned one (`MC_next_lists_mixed`). It would end D-7 and
the refusals of older writers (`MvccError::RollbackRecord`), and the walk past them in
`get_latest_commit`. An embedder with a `Storage` of its own sees them today, `WriteKind::Rollback` and
the error stay in the public API either way, and a comment in the crate's tests expects them
(`tests/percolator_cleanup.rs:122`; no test asserts one): a decision for the operator.

**Hazards the model does not cover** (found by reading, for whoever writes the lists):

- *Two collections of one key at once.* The mutex excludes them today, and nothing in the documents
  forbids them. With different watermarks they cut at different places: the one that cuts higher
  walks nodes the other is about to detach, or has. Each link has to be taken by an exchange, so that
  every node is retired by one of them; a node retired twice is freed twice.
- *`gc_data` reads the records and cuts the values.* Between the two another collection can cut
  further. That is harmless as long as the cut only ever removes values below the one it keeps.
- *A deleted key (D-9).* If an empty list is taken out of the outer map, a `put_write` that loaded the
  list before must not add to it any more: it needs a mark that ends the list, and a retry through the
  map. `insert_if_absent` for a new key has the same race with that removal.
- *A walk of the outer map* (`scan_write_keys`) while a key comes back: it may be answered twice or not
  at all; the collection has to bear both.

## 5. The transaction ID without `std` (HLC)

The model takes the IDs of transactions as distinct; that is a premise, not a result. Two
transactions with one ID take each other's lock for their own (`storage.rs:124`,
`percolator.rs:824, 869, 884`), and every invariant above can fail. One timestamp of the oracle and a
counter keep the premise as long as the oracle never gives a timestamp twice to users of one
storage, which the storage needs anyway (values are kept under `(key, start_ts)`). Two things follow:

- The first `begin` of a database may be made by many threads at once, and each of them may take a
  timestamp for the prefix. Two prefixes in use are harmless, since each is a timestamp of its own; one
  prefix with two counters is not, nor is a count that is used before its prefix is there.
- After a restart over a storage that still holds locks, an oracle that starts again too low
  (`LocalTimestampOracle::new()` instead of `with_initial`) can give a new transaction the ID of a dead
  one, whose lock it then takes for its own. With a random UUID that lock stays a foreign one. The
  documents of `with_initial` should say so.

## 6. How to use this page

- The invariants: `spec/base.tla`. A model of the new code can be this one with the switches on;
  `spec/check.sh` with `ONLY='^MC_next'` runs the 26 configurations in about 49 minutes.
- The mistakes to plant in the new code are the names after `MC_seeded_next_`, and the three the plan
  names are among them.
- The harness (`harness/`) records the calls of the storage and the oracle; with the new commit its
  hooks in `commit_registered` have to move, and `Trace.tla` has to run with the switches on.
