# Analysis report: kovan-stm at 8eba37a

Phase 1 (code analysis) of the Specular check of this crate. The handoff is
`modeling-brief.md`; this file is the audit trail.

## Scope

The library code of `kovan-stm/`: the variables, the transactions, the retry loop. The core
crate `kovan` is not analysed here (it has its own check, `autospec/kovan/`); it was read where
this crate calls it, to learn what those calls may do. The other crates of the workspace are not
analysed.

`kovan-stm/src` is byte for byte the one of kovan 0.2.6 (`diff -r` against `7355dc8` is empty):
the pull request changes nothing in it, and every finding below is in the last release too.

Category B (concurrent / lock-free): the code is atomic operations on shared words.

## What was read

| File | Lines | Read |
|------|-------|------|
| `kovan-stm/src/transaction.rs` | 458 | all |
| `kovan-stm/src/lib.rs` | 219 | all |
| `kovan-stm/src/var.rs` | 88 | all |
| `kovan-stm/src/node.rs`, `errors.rs` | 45 | all |
| `kovan-stm/Cargo.toml`, `tests/`, `examples/stmbench.rs` | | all |
| `kovan/src/guard.rs` | 2,223 | the parts this crate runs: 45-95, 236-291, 568-712, 1120-1276, 1422-1635, 1784-1809, 1995-2223 |
| `kovan/src/reclaim.rs` | 394 | 260-352 |
| `kovan/src/node.rs` | | 78-172 |
| `kovan/src/lib.rs` | 199 | 1-80 |
| `proofs/tla/stm/README.md`, `EXPECTED.txt` | | all; the modules were not read |
| `proofs/lean/Kovan/Stm.lean` | | the statements of its introduction and of the lock word |

## Bug archaeology

- All ten commits that touch `kovan-stm/src` were read: 26983de (first version), a428fd3,
  7d0c6fe (variables behind an `Arc`, the lock's address in the read entry, the last node retired
  by the variable's drop: before it that node leaked), c1fb3d0 (the read set a `BTreeMap`),
  c74747b (shuttle), 0f88841 (a commit that met a held lock kept its locks), 01d8a16 (a committed
  value was dropped twice), f691cc5 (a repeated read was not checked), 347d17f (documentation),
  2c45b0e (0.2.1: the back-off, `try_atomically`, the guard dropped before the wait).
- The two protocol defects of the past, 0f88841 and f691cc5, are an abort path that forgot its
  locks and a read that skipped its check. They pointed at Scenarios 2, 6 and 1.
- The project's ledger of defects (`docs/REGRESSIONS.md`, not in the repository, 18 entries): the
  crate is named in R2 only (a pin after the thread's exit). `CHANGELOG.md` names it for the
  back-off and for `try_atomically`.
- GitHub: no issue mentions the STM, a `TVar` or a transaction. Merged pull requests on it: #30,
  #32, #33 (its model, and the defects the model found), #34, #41, #52. Titles and bodies were
  read, not review threads.
- The tests (`integration`, `stress`, `reread`, `drops`, `ownership`, `steady_memory`,
  `thread_exit`, `try_atomically`, `shuttle_stm`, the wasm adaptations) contain no nested
  transaction, no variable used by two engines, no destructor of a stored value that runs a
  transaction (`thread_exit` runs some in the destructor of a thread-local), and no closure or
  hook that panics.
- The repository's own model (`proofs/tla/stm`, 38 configurations, fixed programs, one engine)
  states what it leaves out: `StmError::User`, memory orderings, and it never lets a destructor
  run inside a commit or a closure start a transaction. The scenarios of this brief start where
  it stops.

## Findings

Five suspected defects. Line references and evidence: the brief's section 6.2. Each was checked
for a compensating mechanism before it was recorded. All five were reproduced afterwards
(`confirmed-bugs.md`).

- **STM-1, a destructor's transaction inside a commit.** Looked for: a check that the thread is
  already inside a commit (none: `try_atomically` keeps no per-thread state); a bound on the
  retries (none: `lib.rs:124-179` loops until the commit or a user error); a rule in the
  documentation against transactions in destructors (none); a promise of kovan not to run
  destructors inside a retire (the opposite: `kovan/src/lib.rs:63-65`). When destructors really
  run there: a retire drains the thread's list of released batches at its end
  (`kovan/src/guard.rs:1258-1260`), and that list is not empty when
  - every slot can skip the batch the retire just submitted (`guard.rs:1624-1633`): all of its 64
    nodes were born after the epoch the committing thread published. A transaction that only
    stores publishes no newer epoch after its pin, so values another thread committed since then
    qualify;
  - the thread's pin moved batches another thread's retire had left in its slot onto the list
    (`guard.rs:675-686`), or the epoch advance of a retire helped another thread.

  So it needs no unusual program: four threads that replace a value whose destructor lowers a
  counter, both in the STM, stop for good within seconds (`repro/results/tally.txt`).
- **STM-2, a panic that crosses a commit.** In this tree the crate always builds kovan with its
  `std` feature (`kovan-stm/Cargo.toml` takes the default features), and kovan then catches the
  panic of a destructor. So the path is closed today, with one exception that belongs to the
  core's findings (D-1, below). It opens in a build of kovan without `std`. Both were reproduced.
  The proof-coverage audit of this pull request names the second, by reading, among what no model
  covers (G12). This analysis did not know of it then.
- **STM-3, two engines on one variable.** Looked for: an engine's identity in the variable or in
  the transaction (none), a debug assertion (none), a sentence in the documentation (none; `TVar`
  says that concurrent access is "managed by the STM"). Memory safety does not depend on the
  clock: the swap, the retire and the guards are the same whatever the engine. The proof-coverage
  audit of this pull request suspects one of the three effects, the torn read, as F-6, by reading.
  This analysis did not know of it then.
- **STM-4, a transaction inside a closure.** Looked for: a check, a sentence, a test: none. The
  outer transaction's retry runs the inner one again, so the conflict repeats every time.
- **STM-5, a commit hook that panics.** The vector's iterator drops the later hooks. Nothing in
  the state of the variables is wrong. The sibling case, a rollback hook that panics while the
  closure's own panic unwinds, aborts the process by the rules of the language.

### Where the crate relies on contracts the core's findings break

Not reported again here; `autospec/kovan/confirmed-bugs.md` has them.

- D-1 (a guard after a caught thread-ID panic protects nothing): `try_atomically` pins at
  `lib.rs:129`. After a caught panic of that pin, later transactions of the thread clone from
  nodes nothing protects (`transaction.rs:229`). The same state has a second effect here: a
  transaction that only stores asks for the thread's ID for the first time inside its commit
  (`transaction.rs:79`, `kovan/src/guard.rs:1252`), and if no ID is free the panic crosses the
  publication: STM-2 with `std`.
- D-2 (a guard used after the thread's exit): not directly, a transaction makes its own guard.
- D-3 (dropping an old guard ends a later section): a guard of the user's, made before the exit
  and dropped inside the closure of a transaction that runs after it, would end the section of
  that transaction.
- D-4, D-5 (state after a retire or an exit without an ID): `TVarInner::drop` pins and retires
  (`var.rs:56-66`). With no ID left that pin panics inside a destructor, which is F-8 of the
  proof-coverage audit; not tried here.
- D-6 (a claim that panics with an ID free) makes the first of these easier to reach.

## Observations (not in the ledger)

- **The comment at `transaction.rs:313-322` is wrong in its first half.** It says that a clock
  moved by an aborting commit makes other transactions abort. Every decision compares two numbers
  that come from the clock: a version is newer than a read version exactly when its commit moved
  the clock after that attempt read it. An extra step in between changes neither side of that. The
  real cost of the step is the cache line of the clock.
- **Its second half needs a condition.** Moving the clock after the validation is right with
  sequentially consistent atomics (checked, `spec/MC_info_clock_after_validation.cfg`), but the
  clock's `AcqRel` step before the validation is also what makes a commit's validation see the
  locks of every commit with a smaller version. Moved after it, two commits that each read what
  the other writes can both miss the other's lock with the orderings the code has (checked,
  `spec/weak_clock_late.cfg`). The lock's compare-exchange and the validation's loads would have to
  be `SeqCst`, or a `SeqCst` fence would have to stand between them
  (`spec/weak_clock_late_fence.cfg`).
- **Nodes are allocated with the locks held** (`transaction.rs:69`), one per variable written.
  Allocated in `store` instead, the entry could own the node, which also saves the entry's own copy
  of the value and shortens the time the locks are held. Not measured.
- **Hooks run under the attempt's guard** (`lib.rs:129-158`): a commit hook that does slow I/O, as
  its documentation invites, holds back the reclamation of what was live at the attempt's begin
  for as long as it runs.
- **`atomically`'s warning is inexact**: "It will block the entire STM" (`lib.rs:58`). A closure
  holds no lock while it runs.
- **Stale texts**: `store` describes a `committer` closure that is gone (`transaction.rs:235-239`),
  `var.rs:10` names `WriteEntry::lock_atomic`, which does not exist, and `load` speaks of `TVar`
  clones (`transaction.rs:173`), but `TVar` is not `Clone`.
- **`kovan-map` is a dependency no source file uses.** Only two features forward to it.
- **Under shuttle the clock is a plain `std` atomic** (`lib.rs:28`), so the scheduler never
  preempts between the clock's step and its neighbours.

## Not a defect, checked

- **A failed load the closure ignores.** `load` returns `Err(Retry)` and no value. A closure that
  drops the error and commits has still read a snapshot; the variable is not in its read set
  because it was not read. The model checks it (`spec/MC_swallow.cfg`). The commit may then follow
  a branch no serial run would take (the "load failed" branch); that is the closure's doing, and a
  word in the documentation would help.
- **A panic in the closure or in `T::clone`**: no lock is held before `commit`; the transaction's
  drop runs the rollback hooks, then the guard drops.
- **A panic of a value's destructor on an abort path**: the locks are released before the write set
  is dropped (`transaction.rs:284`, `304`, `351`).
- **The nested `pin()` and the allocation inside `Write::commit`**: the first changes a counter,
  the second aborts the process when it fails. Neither unwinds.
- **The lock loop**: a failed `compare_exchange_weak` stores the word it found in `current` and the
  loop looks at its lock bit again; the version compared afterwards is the one that was locked.
- **Abort paths release exactly what was taken**: `range(..id)` before the lock of `id` is held,
  `range(..=id)` after, `values()` once all are.
- **`>` in the version checks**: with one engine a variable's versions only grow (the lock is held
  from before the clock's step until the store), so `>` and `!=` agree.
- **Reuse of a variable's address** as another variable's id: every entry holds an `Arc`, so the
  address stays taken for the whole attempt.
- **Two `Transaction` values swapped between nested closures**: refused by the compiler, the
  lifetimes are invariant.
- **Send and Sync**: `TVar<T>` asks for `T: Send + Sync`; `Transaction` holds a raw pointer and is
  neither.
- **Orderings of a load against a commit.** A load that finds a node took it from a swap
  (`AcqRel`), so the lock that commit took before is visible to the load's second look at the
  word. A load that finds a new version took it from a `Release` store, so the node of that version
  is visible. An attempt whose read version is at least a commit's version read the clock from that
  commit's step or a later one, so that commit's locks are visible to it. The clock's steps form one
  order, so of two commits the later one's validation sees every lock the earlier one had taken.
  `spec/weak.tla` checks this argument on small programs.
- **Overflow of the clock**: 2^63 commit attempts.

## Progress (what the code guarantees)

- No deadlock between commits: an attempt never waits while it holds a lock.
- Not non-blocking: a thread stopped inside a commit blocks every transaction that touches a
  variable it has locked.
- A transaction that runs with no overlapping transaction commits at its first attempt (checked as
  `AbortHasCause`), with the exceptions STM-1, STM-3 and STM-4.
- Checked on four programs (`spec/MC_live_update.cfg`, `_transfer`, `_ring`, `_onesided`):
  transactions that store whatever they read of each other's, and transactions of which only one
  reads what the other stores, all commit under a fair schedule.
- Two that each read a variable the other stores, and do not store it themselves, can abort each
  other for good (`spec/MC_live_cross.cfg`); the back-off makes that unlikely and does not
  exclude it.
- A long read-only transaction can be starved by writers (`spec/MC_live_starved_reader.cfg`):
  every commit on a variable it has not read yet makes it start again.
