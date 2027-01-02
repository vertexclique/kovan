# Modeling brief: kovan-stm, transactions on versioned variables

Source: this repository at `8eba37a` (pull request #53, kovan 0.2.7). `kovan-stm/src` is byte
for byte the one of kovan 0.2.6 (`7355dc8`). Every `file:line` below is in `kovan-stm/src/` at
that revision unless it names another crate. Audit trail: `analysis-report.md`. Defects as
data: `defect-ledger.json`.

## 1. System overview

- **System:** kovan-stm, Rust, 810 lines in five files (`transaction.rs` 458, `lib.rs` 219,
  `var.rs` 88, `node.rs` 24, `errors.rs` 21).
- **Category B (concurrent / lock-free).** Every step is an atomic instruction on a shared word:
  the version clock, a variable's version lock, a variable's node pointer. No message passing,
  no disk.
- **Algorithm:** TL2 (transactional locking with a global version clock). An attempt reads the
  clock (its read version), reads variables optimistically and checks each against that version,
  buffers its writes, and at commit locks its write set, moves the clock, validates its read
  set, and publishes.
- **Deviations from the reference that matter here:**
  - A commit locks in address order (`BTreeMap`, `transaction.rs:104`) and gives up at once on a
    lock another commit holds (`transaction.rs:280-286`). The reference spins for a bounded time.
  - A variable holds a pointer to a node; a commit swaps the pointer and hands the old node to
    kovan (`transaction.rs:67-83`). So a commit calls into the reclaimer, and through it into
    destructors, while it holds locks.
  - The clock is a field of an engine, `Stm` (`lib.rs:31-36`), and there can be many; a variable
    does not record which one it belongs to (`var.rs:77`, `lib.rs:182-185`).
  - No shortcut when nobody else committed since the begin (the reference skips validation then).
- **Concurrency model:** OS threads. One attempt of one closure runs on one thread
  (`Transaction` holds a raw pointer and is not `Send`). Shared state: the clock of each engine,
  and per variable one word (`version_lock`: bit 0 locked, the rest the version) and one pointer.
- **Atomic steps:**

| Step | Code | Notes |
|---|---|---|
| pin, then load the clock | `lib.rs:129`, `transaction.rs:131` | the read version `rv` |
| load, word first | `transaction.rs:192-197` | locked or newer than `rv`: `Err(Retry)` |
| load, pointer | `transaction.rs:200` | under the attempt's guard |
| load, word again | `transaction.rs:203-206` | locked or changed: `Err(Retry)` |
| load, record or compare | `transaction.rs:209-224` | private |
| load, clone the value | `transaction.rs:227-230` | reads the node's memory |
| commit, lock: load the word | `transaction.rs:278` | locked: unlock what was taken, abort |
| commit, lock: compare-exchange | `transaction.rs:287-295` | weak, looped, the word re-examined |
| commit, compare with the read entry | `transaction.rs:299-307` | newer: unlock, abort |
| commit, move the clock | `transaction.rs:323-324` | `wv = old + 2`, before the validation |
| commit, validate one read entry | `transaction.rs:332-347` | skips what it wrote |
| commit, publish one variable: swap | `transaction.rs:72-74` | |
| commit, publish one variable: retire | `transaction.rs:79` | kovan may run destructors here |
| commit, publish one variable: unlock | `transaction.rs:82` | stores `wv` |
| abort, unlock one variable | `transaction.rs:91` | `fetch_and(!1)`, in address order |
| end: hooks, guard | `transaction.rs:113-124`, `365-367`, `lib.rs:158` | hooks before the guard's drop |

## 2. Scenarios

### Scenario 1: what a running attempt sees

**Mechanism**: an attempt has no lock while its closure runs. That every value it sees belongs
to one state of the variables rests on three checks for each load (not locked, not newer than
`rv`, unchanged across the pointer's load) and on the order of a commit's steps (locks, then the
clock, then the pointers, then the versions).

**Evidence**:
- Intent: "Post-validate: check lock again to ensure consistent snapshot"
  (`transaction.rs:202`); "a transaction that read both would see two values of it"
  (`transaction.rs:190-191`). The word opacity is not used, but these comments ask for it: a
  running attempt, not only a committed one, must not see a torn state.
- A read-only transaction commits with no validation (`transaction.rs:266-273`), so its result
  is right only if every attempt's reads are a snapshot.
- Historical (reference only): f691cc5, a repeated read of a variable was answered without a
  check; found by the repository's own model.

**Affected code paths**: `Transaction::new`, `Transaction::load`, the read-only branch of
`commit`.

**Suggested modeling approach**:
- Variables: the clock; per variable the word (locked, version) and the current node; per
  attempt `rv`, the read set (version and node), the program counter.
- Actions: one per row of the table above. The closure is the most general one: any variable
  next, repeats included, any end (a commit with any write set, `Err(Retry)`, `Err(User)`, a
  panic).
- Granularity: the three loads of `load` must stay separate; the clone is a step of its own so
  that the node's lifetime is checked.

**Priority**: High
**Rationale**: it is what the crate is for, and every other scenario builds on it.

### Scenario 2: commits against commits

**Mechanism**: two commits exclude each other only by the lock bits; the read set is validated
one word at a time after the clock moved; a lock not given back stops every later transaction on
that variable for good.

**Evidence**:
- The lock loop with its three exits (`transaction.rs:276-308`), the validation
  (`transaction.rs:331-354`), the publication (`transaction.rs:357-359`).
- Historical (reference only): 0f88841, a commit that met a held lock kept the ones it had;
  01d8a16, a committed value was dropped twice.
- The comment at `transaction.rs:313-322` says a clock moved by an aborting commit makes other
  transactions abort, and proposes to move the clock after the validation. Both statements need
  a check (see the analysis report: the first is not so, the second needs stronger orderings).

**Affected code paths**: `Transaction::commit`, `Write::commit`, `unlock`.

**Suggested modeling approach**:
- Variables: per attempt the write set, the locks it holds (with a ghost owner per variable),
  the write version, the read entry being validated, the entry being published.
- Actions: lock load, lock compare-exchange (its failure re-examines the word), abort one unlock
  at a time, the clock, one read entry at a time, then swap, retire and unlock for each
  variable.
- History: for each attempt what it read (which node), what it wrote, when it ended; the
  committed transactions and every attempt's reads must form an acyclic dependency graph that
  respects real time.

**Priority**: High
**Rationale**: a lost update or a write skew would hide here.

### Scenario 3: user code that runs while a commit holds its locks

**Mechanism**: `Write::commit` retires the node it replaced before it unlocks the variable, and
it does so inside the loop over the write set, so all later variables are locked too. A retire
can run destructors of values freed by kovan, of any type, on the calling thread. That code is
the user's.

**Evidence**:
- `transaction.rs:79` (retire) comes before `transaction.rs:82` (unlock), inside
  `transaction.rs:357-359`. The end of `Write::commit` drops the entry's `Arc`
  (`transaction.rs:68`); if it was the last, `TVarInner::drop` retires again (`var.rs:56-66`),
  with the later variables still locked.
- kovan documents it: "The destructors of retired values run inside these operations"
  (`kovan/src/lib.rs:63-65`). A retire that submitted a batch no slot has to hold, or that finds
  batches released earlier, runs them before it returns (`kovan/src/guard.rs:1258-1260`), under
  the caller's live guard or not.
- The crate's own rule for hooks shows that code of the user is meant to run without locks:
  "This closure will run *after* all locks are released" (`transaction.rs:142`).
- A destructor may run a transaction: kovan allows it any operation, kovan-stm says nothing
  against it. If that transaction touches a variable the interrupted commit has locked, its load
  or its own commit finds the lock, returns `Retry` and tries again (`lib.rs:139-153`, `178`),
  and the only thread that can unlock is the one that spins. (STM-1)
- A destructor that panics is caught by kovan only with its `std` feature
  (`kovan/src/reclaim.rs:338-347`). Without it the panic leaves the commit through the loop and
  the remaining locks stay set. (STM-2)

**Affected code paths**: `Write::commit`, `Transaction::commit` step 4, `TVarInner::drop`,
`try_atomically`'s retry loop.

**Suggested modeling approach**:
- Variables: a stack of frames per thread, so that a transaction can start inside another's
  commit; a budget of destructors.
- Actions: the retire step may push a frame that runs a transaction (a destructor), and, as a
  fault that is off by default, may end the commit with its locks held (a panic that crosses).
- The proposed repair (publish and unlock every variable, then retire) as a switch, checked by
  the same invariants.

**Priority**: High
**Rationale**: the one place where the crate runs foreign code inside its critical section.

### Scenario 4: a transaction inside a transaction's closure

**Mechanism**: `atomically` called in a closure starts an independent transaction on the same
thread (`lib.rs:115-180` keeps no per-thread state). It commits on its own. Whatever it writes
that the outer transaction also read is, for the outer one, a conflicting commit.

**Evidence**:
- No check and no word in the documentation (a search for "nest" in `kovan-stm/` finds nothing).
- If the inner transaction writes a variable the outer one read, the outer commit fails its
  version check (`transaction.rs:301` or `343`); if the outer one loads the variable after, the
  load fails (`transaction.rs:195`). Each retry runs the inner transaction again, so the outer
  one can never commit, and the inner effect is applied once per attempt. (STM-4)

**Affected code paths**: `try_atomically`, `Transaction::load`, `Transaction::commit`.

**Suggested modeling approach**: the frame stack of Scenario 3; an action `Nest` that is enabled
while a closure runs.

**Priority**: Medium
**Rationale**: a mistake that is easy to make through helper functions, with an endless loop as
its result.

### Scenario 5: one variable, two engines

**Mechanism**: versions of a variable are compared with the clock of whatever engine runs the
transaction. Two engines have two clocks with no relation.

**Evidence**:
- `Stm::new` is public and `const` (`lib.rs:40`), a global engine exists beside it
  (`lib.rs:189`), `TVar::new` is public and takes no engine (`var.rs:81`), and `Stm::tvar`, whose
  documentation says "managed by this STM", is `TVar::new` (`lib.rs:182-185`). Nothing says that
  a variable must stay with one engine; `TVar` says "Concurrent access is safe and managed by the
  STM" (`var.rs:71`).
- Three effects follow from the comparisons: a version above the other engine's clock makes
  every load retry for good (`transaction.rs:195`); two commits can give a variable the same
  version, and the check at `transaction.rs:301` then misses a write in between; a clock far
  ahead of the versions accepts a write made after the attempt began (`transaction.rs:195`
  again). (STM-3)

**Affected code paths**: `Stm::new`, `Stm::tvar`, `Transaction::load`, `Transaction::commit`.

**Suggested modeling approach**: a set of engines, each with its clock; a constant that maps
each thread to the engine it uses.

**Priority**: Medium
**Rationale**: silent loss of updates, but only for a program that mixes engines.

### Scenario 6: aborts, hooks, panics, and who makes progress

**Mechanism**: an attempt can end in eight ways (commit, read-only commit, a failed load, a held
lock, an old version, a failed validation, `Err`, a panic). Each must give back what it took,
publish nothing, and run the right hooks.

**Evidence**:
- `Drop for Transaction` runs the rollback hooks unless `committed` (`transaction.rs:113-124`).
- A commit hook that panics leaves the loop at `transaction.rs:365-367` with the later hooks
  unrun, after the commit took effect; the caller sees a panic and no result. (STM-5)
- Progress is not stated anywhere. What the code gives: an attempt never waits while it holds a
  lock, so there is no deadlock between commits; a thread stopped inside a commit blocks every
  transaction on its variables; two transactions that each read what the other writes can fail
  each other's validation again and again. `back_off` (`lib.rs:210-219`) makes that unlikely.

**Affected code paths**: `try_atomically`, `Drop for Transaction`, `unlock`, `back_off`.

**Suggested modeling approach**: the ends of the closure as actions; an abort is allowed only if
an overlapping transaction caused it (a safety form of "a transaction that runs alone
commits"); liveness for programs that do not cross, and a witness of the endless mutual abort
for two that do.

**Priority**: Medium
**Rationale**: the abort paths had a defect before (0f88841), and the guarantee has to be known.

## 3. Modeling recommendations

### 3.1 Model

- **The clock, the lock words, the node pointers** at the grain of the table in section 1.
- **The most general closure**: any loads up to a bound, any write set, any end. Stores are
  private until the commit, so they are folded into the choice of the write set at the closure's
  end; a load of a variable already stored is answered from the write set and touches nothing
  shared.
- **Nodes and guards**: a node is named by the attempt that wrote it. A retire records the
  threads that hold a guard; the node is freed at the moment the last of them drops it, the
  earliest moment kovan's contract allows.
- **Frames**: a transaction in a closure, a transaction in a destructor.
- **Engines**: one, or two with separate clocks.
- **History**: reads, installs and ends of every attempt, for the dependency graph.
- **How they interact**: a commit's retire step can start a new frame whose loads meet the locks
  of the frame below; a nested commit moves the clock under the outer attempt.

### 3.2 Do not model

- **kovan's reclamation itself**: taken as its documentation states it (a guard protects what
  was loaded under it; a retired value is dropped once, later, on any thread, inside any kovan
  call). It has its own check in `autospec/kovan/`. Where this crate relies on a contract that
  check found broken is listed in `analysis-report.md`.
- **Memory orderings in the main model**: its atomics are sequentially consistent. The
  orderings the code writes (`Acquire`, `Release`, `AcqRel`, `Relaxed`) are the subject of a
  second, smaller model of the same protocol (`spec/weak.tla`), in which a load may return an old
  value unless a happens-before edge forbids it.
- **Reference counts of the variables**: an entry holds an `Arc`, so the word it points to
  outlives the attempt (`transaction.rs:31-33`, `51-56`); checked by reading.
- **Values' types** (`dyn Any`, the downcast): sequential code, checked by reading.
- **The back-off's length**: a wait between attempts changes no order the model does not already
  have.
- **Clock overflow**: 2^63 commit attempts.
- **Features `recycle` and `shuttle`**: the first changes where a node's memory comes from, the
  second is a test build.

### 3.3 Fault model

| Fault | Effect in this system | Relevant to |
|-------|-----------------------|-------------|
| Thread interleaving | Any thread can be preempted between two rows of the step table | baseline |
| A thread stops for good | Safety must hold with any thread stopped anywhere; a commit that stops blocks its variables | baseline, Scenario 6 |
| The closure panics | The attempt's drop runs its rollback hooks, no lock is held yet (`lib.rs:135`) | Scenario 6 |
| The closure returns `Err` | `Retry` and `User` roll back (`lib.rs:139-156`) | Scenario 6 |
| The closure ignores a failed load | `Err(Retry)` is an ordinary value the closure can drop | Scenario 1 |
| A destructor runs inside a retire | Code of the user with locks held (`transaction.rs:79`) | Scenario 3 |
| A destructor panics | Caught by kovan with `std`; crosses the commit without it (`kovan/src/reclaim.rs:338-347`) | Scenario 3 |
| A hook panics | The later hooks do not run (`transaction.rs:365-367`, `118-121`) | Scenario 6 |

### 3.4 Assumptions

- An allocation that fails aborts the process: no error path inside a commit.
- A nested `pin()` changes a counter and cannot fail (`kovan/src/guard.rs:631-643`). So the only
  call in the publication loop that can run foreign code or panic is the retire (and the drop
  of the entry's `Arc`, which is one more retire).
- A closure does what the bounds of a configuration let it do; it has no effect of its own on
  shared state other than nested transactions.
- One engine for all transactions on a variable: assumed by the protocol, stated nowhere. Not
  taken for granted: recorded as STM-3.
- A closure does not start a transaction: assumed by nothing in the code and stated nowhere.
  Recorded as STM-4.

## 4. Proposed extensions

| Extension | Variables | Purpose | Scenario |
|-----------|-----------|---------|----------|
| Version clock and lock words | `clock`, `word`, ghost `owner` | the TL2 protocol | 1, 2 |
| Nodes and their lifetime | `node`, `retired` | a clone reads a live node; a node is retired once, unlinked | 1, 2 |
| Frames | `stack` | nested transactions, destructors inside a commit | 3, 4 |
| Engines | `clock[e]`, `EngineOf` | two clocks over one variable | 5 |
| History | `hist`, `chain` | the dependency graph of attempts | 1, 2, 5 |
| Causes of an abort | ghost `odd` | an abort needs an overlapping transaction | 3, 4, 5, 6 |
| Orderings | per-thread views, messages (`weak.tla`) | the orderings the code writes | 1, 2 |

## 5. Proposed invariants

| Invariant | Type | Description | Targets |
|-----------|------|-------------|---------|
| Serializable | Safety | the committed transactions' dependency graph (reads-from, overwrites, read-before-overwrite, real time) has no cycle | Scenarios 2, 5 |
| Opaque | Safety | the same graph with every attempt in it, a running or aborted one as a reader, has no cycle | Scenario 1 |
| SnapshotAtRv | Safety | what an attempt has read is the state at its `rv`: no version it read is newer, none was overwritten at or below it | Scenario 1 |
| CommitAtWv | Safety | a commit that passed its validation read nothing that was overwritten below its `wv` | Scenario 2 |
| NoLostUpdate | Safety | the node a commit replaces is the node the transaction read, if it read that variable | Scenarios 2, 5 |
| VersionsGrow | Safety | a variable's version only grows, and never passes the clock | Scenario 2 |
| LockOwned | Safety | a set lock bit belongs to a live commit that knows it holds it | Scenarios 2, 3, 6 |
| AbortNoTrace | Safety | an attempt that did not commit installed no node and holds no lock | Scenario 6 |
| LoadsLiveNode | Safety | a clone reads a node that has not been freed | Scenario 1 |
| RetiredOnce | Safety | a node is retired once, after it was unlinked | Scenario 2 |
| HooksRight | Safety | commit hooks run after the commit and with no lock held; rollback hooks run only without a commit | Scenario 6 |
| AbortHasCause | Safety | an attempt aborts only because of a transaction of another thread that overlaps it | Scenarios 5, 6 |
| NoSelfDeadlock | Safety | no transaction is blocked by a lock its own thread holds in an enclosing frame | Scenario 3 |
| NoSelfDoom | Safety | no transaction is aborted by a transaction nested in it | Scenario 4 |
| Terminates | Liveness | under weak fairness every transaction commits, asked of fixed programs (MC-8) | Scenario 6 |

## 6. Findings pending verification

### 6.1 Model-checkable

| ID | Description | Expected invariant violation | Scenario |
|----|-------------|----------------------------|------------|
| MC-1 | Can any attempt, running, aborted or committed, see values of two different states? | Opaque, SnapshotAtRv | 1 |
| MC-2 | Can two commits lose an update or skew a write? | Serializable, NoLostUpdate, CommitAtWv | 2 |
| MC-3 | Can an attempt end with a lock set or a write published it should not have? | LockOwned, AbortNoTrace | 2, 6 |
| MC-4 | Can a destructor that runs inside a commit wait for that commit? | NoSelfDeadlock | 3 |
| MC-5 | Does a panic that crosses the publication leave locks behind? | LockOwned | 3 |
| MC-6 | Can a nested transaction keep its outer one from ever committing? | NoSelfDoom | 4 |
| MC-7 | What do two engines on one variable break? | NoLostUpdate, Opaque, AbortHasCause | 5 |
| MC-8 | Which programs terminate under a fair schedule? | Terminates | 6 |
| MC-9 | Are the orderings the code writes enough, and would they be with the clock moved after the validation, as the comment at `transaction.rs:321` proposes? | Serializable in `weak.tla` | 1, 2 |

### 6.2 Defect ledger

| ID | Location | Trigger | Wrong behavior | Evidence | Category | Verification | Scenario | Known |
|----|----------|---------|----------------|----------|----------|--------------|----------|-------|
| STM-1 | `transaction.rs:67-83`, `357-359` | A destructor that kovan runs inside a commit's retire starts a transaction on a variable that commit still has locked | The destructor's transaction retries for good, the commit never finishes, and every other transaction on its locked variables retries for good too. A destructor that is only slow holds the locks for its duration | `transaction.rs:79` before `82`; `kovan/src/guard.rs:1258-1260`; `kovan/src/lib.rs:63-65`; the rule for hooks at `transaction.rs:142` | concurrency | MC | 3 | none |
| STM-2 | `transaction.rs:67-83`, `357-359` | A panic leaves a retire inside a commit: a panicking destructor in a build of kovan without its `std` feature | The variable being published and all later ones of the write set stay locked for good; part of the write set is published | `kovan/src/reclaim.rs:338-347`; no unwind guard around `transaction.rs:357-359` | low-level | MC | 3 | none |
| STM-3 | `lib.rs:31-45`, `182-185`; `var.rs:77-84` | One `TVar` is used by transactions of two `Stm` engines | Lost updates, torn snapshots in committed read-only transactions, or a transaction that retries for good with nobody else running | `transaction.rs:195`, `301`, `343`: versions compared with an unrelated clock | protocol | MC | 5 | none |
| STM-4 | `lib.rs:115-180` | A closure calls `atomically` and that transaction writes a variable the outer one reads | The outer transaction never commits; the inner one's effect is applied again at every attempt | `transaction.rs:195`, `301`, `343`; no check, nothing in the documentation | protocol | MC | 4 | none |
| STM-5 | `transaction.rs:364-367` | A commit hook panics | The transaction has committed, the hooks after it are dropped unrun, and the caller gets a panic in place of the result | `transaction.rs:362-369` | low-level | CR | 6 | none |

## 7. Reference pointers

- Audit trail: `analysis-report.md`.
- Key source: `transaction.rs:174-231` (load), `259-370` (commit), `67-93` (publish, unlock);
  `lib.rs:115-180` (the retry loop), `210-219` (back-off); `var.rs:24-66` (the variable and its
  drop).
- kovan: `kovan/src/lib.rs:63-65` (destructors run inside operations), `guard.rs:45-95`
  (`Guard`), `1139-1261` (retire), `2019-2068` (the contract of `retire`),
  `reclaim.rs:310-352` (destructors, the catch).
- Reference: Dice, Shalev and Shavit, Transactional Locking II (2006). Opacity: Guerraoui and
  Kapalka, On the correctness of transactional memory (2008).
- Hand-written model in this repository, not used to build this one: `proofs/tla/stm`. Its
  README was read for its scope and its stated limits; its modules were not.
