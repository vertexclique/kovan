# Confirmed defects: kovan-stm at 8eba37a (pull request #53)

Five defects. The pull request changes nothing in this crate (`kovan-stm/src` is byte for byte
that of kovan 0.2.6, `7355dc8`), and all five reproduce the same way on 0.2.6. None of them is
in the protocol that commits a transaction: for programs that keep a variable to one engine,
start no transaction inside another one, and whose destructors and hooks neither run
transactions nor panic, no defect was found (`summary.md` says what was checked, and to what
bounds). The five are what happens outside that.

Setup of every reproduction: Linux x86-64 with 16 threads, rustc 1.99.1, `--release`, the crate
`repro/` beside this file (its tests depend on `kovan-stm` and `kovan` by path and use only
their public API). A test here states what a caller can expect and fails on the defect. A
transaction that `atomically` would retry for good gives up in the tests after two seconds
(`within` in `repro/tests/common/mod.rs`); that it would go on for good is what the code says
and what the model shows. The outputs below are those of one run; the counts of all runs are
in `repro/results/tally.txt`. Model checking: `spec/RESULTS.txt`; the counterexamples, one
line a step: `spec/counterexamples/`. Every line reference is to `kovan-stm/src/` unless it
names another crate.

---

## Entry 1: A destructor that starts a transaction inside another transaction's commit hangs both for good, and every transaction on the variables that commit has locked

- **Finding ID**: STM-1
- **Source**: MC (`spec/MC_hunt_dtor_in_commit.cfg`, `spec/MC_hunt_dtor_in_commit_live.cfg`);
  first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `transaction.rs:67-83`, `transaction.rs:357-359`

### Impact

A call to `atomically` never returns: it retries for good on one CPU, inside a destructor, inside
the commit of another transaction on the same thread. That commit keeps its locks, so every
other transaction that touches one of its variables retries for good as well. Nothing recovers
it but ending the process. A destructor that is only slow does the same for as long as it runs.

### Trigger scenario

1. A program keeps values in variables, and a value's destructor runs a transaction: it lowers a
   counter, takes the value out of an index, returns something to a pool.
2. A transaction stores several variables, one of which such a destructor's transaction uses.
3. Its commit locks them all, publishes the first, and retires the node it replaced. That
   retire completes a batch of 64, or finds batches released earlier, and kovan runs the
   destructors of the values in them before the retire returns.
4. The destructor's transaction meets a variable the commit has not published yet. It is locked,
   so the transaction starts again, and again: the thread that would unlock it is this one.

How typical: the values need a destructor that runs a transaction on a variable that is stored
together with others. Nothing in the documentation advises against it, and it is an obvious way
to count what is alive. No special timing is needed: a program of four threads that does this and
nothing else, a counter raised by the transaction that puts an entry into a table and lowered by
the entry's destructor, stopped in each of 20 runs, after 18,437 to 3,234,943 entries and
3.1 s at the most.

### Root cause

`Write::commit` retires the node it replaced before it unlocks the variable:

```rust
let old = var.data.swap(...);                                  // 72-74
if !old.is_null() { unsafe { retire_node(old.as_raw()) }; }    // 75-80
var.version_lock.store(version, Ordering::Release);            // 82
```

and it runs inside the loop over the write set (`transaction.rs:357-359`), so the variables after
it are locked too. kovan documents that "the destructors of retired values run inside these
operations" (`kovan/src/lib.rs:63-65`); a retire drains its list of released batches at its end
(`kovan/src/guard.rs:1258-1260`). A load that meets a lock answers `Err(Retry)`
(`transaction.rs:195-197`) and `try_atomically` starts again, without a bound (`lib.rs:124-179`).
Between two threads that is right, because the other one goes on. Here it does not. The crate
keeps this rule for the code it runs itself: a commit hook "will run *after* all locks are
released" (`transaction.rs:142`).

The end of `Write::commit` drops the entry's `Arc`. If it was the last one, the variable's own
drop retires its node there (`var.rs:56-66`), with the later variables still locked: the same.

### Reproduction

`repro/tests/test_bug1_destructor_in_a_commit.rs`, no source modification:

```
cd autospec/kovan-stm/repro && cargo test --release --no-fail-fast --test test_bug1_destructor_in_a_commit -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API, one commit of 128 variables | 20/20 |
| Public API, four threads and a counter, nothing arranged | 20/20 |

The first is `a_transaction_that_a_destructor_runs_commits`, whose commit is made so that its
64th retire frees the first 64 old values. The second is
`alive::a_counter_that_destructors_lower_is_always_lowered`, the program described above.
Observed:

```
a destructor runs; the commit it runs in is over: false
another thread's transaction gave up after 81599 attempts
the destructor's transaction gave up after 364706 attempts
assertion `left == right` failed: (the destructor's transaction committed, another thread's did meanwhile)
  left: (Some(false), false)
 right: (Some(true), true)
...
a destructor's transaction gave up after 1980746 attempts; entries all threads put in meanwhile: 2
18441 entries put in 2.0 s; a destructor stuck after 18437 (0: none)
assertion `left == right` failed: a destructor's transaction was retried for good inside a commit; entries put before it
```

Expected: the destructor's transaction commits, as it does everywhere else.

Controls, reported separately (`control_destructor_in_a_commit.rs`): the same destructor, run by
a flush outside a commit, reads all 128 variables at its first attempt; the same schedule, with
the destructor inside the commit, on variables that commit does not store, commits at its first
attempt. 20 of 20 each.

In the model: `MC_hunt_dtor_in_commit` reaches the destructor's load of a variable its own
thread has locked (NoSelfDeadlock, 13 states), and `MC_hunt_dtor_in_commit_live` a cycle
that a fair schedule never leaves, with a second thread retried for good beside it (Terminates).
A recorded run of the instrumented crate takes the same path (`traces/findings/blocked-1.json`).
With this situation allowed and any transaction in the destructor, every other invariant holds
(`MC_rest_dtor_in_commit`): it hangs, it does not corrupt.

### Suggested fix

Not tested in the code; checked in the model. Publish and unlock every variable first, mark the
transaction committed, and only then hand the replaced nodes to kovan: `Write::commit` split in
two, one method that swaps and unlocks and keeps the old pointer in the entry (which is already
boxed, so nothing more is allocated), and a second pass over the write set that retires them and
drops the entries. It also takes the retires out of the time the locks are held. The model has
this order as a switch: `MC_repair_retire_last` (every invariant), `MC_repair_retire_last_live`
(Terminates) and `MC_repair_retire_last_panic` (with entry 2's panic) all pass.

### Supporting evidence

- Developer intent: `transaction.rs:142` for hooks (above). A transaction in a destructor is
  something the project counts on: `kovan-stm/tests/thread_exit.rs` runs transactions in the
  destructor of a thread-local. Nothing speaks of one in the destructor of a stored value (a
  search for "destructor" and "drop" in `kovan-stm/` and `README.md`).
- Prior reports searched: the repository's issues (none mentions the STM), the pull requests that do
  (#30, #32, #33, #34, #41, #52), the project's ledger of defects (`docs/REGRESSIONS.md`, not in the
  repository), `CHANGELOG.md`, the crate's tests and the repository's own model
  (`proofs/tla/stm/README.md`, which does not let a destructor run inside a commit). Nothing. Limit
  of the search: titles and bodies, not review threads.
- Level: 0 (public API).
- Runs on 0.2.6: the same, 20 of 20 each.
- Logs: `repro/results/tally.txt`.

---

## Entry 2: A panic inside a commit leaves variables locked for good, with part of the transaction published

- **Finding ID**: STM-2
- **Source**: MC (`spec/MC_hunt_dtor_panic.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `transaction.rs:67-83`, `transaction.rs:357-359`

### Impact

The variable being published and every later one of the write set keep their lock bit: every
later transaction that touches one of them is retried for good. The variables before it have
their new values, so the transaction happened in part, and its rollback hooks run all the same.
Nothing recovers it but ending the process.

### Trigger scenario

There are two ways for a panic to leave the retire inside a commit.

1. **kovan without its `std` feature, and a destructor that panics.** With `std` kovan catches the
   panic of a destructor; without it "panicking destructors will leak remaining nodes"
   (`kovan/src/reclaim.rs:336-347`), and the panic goes on into the commit. Today
   `kovan-stm/Cargo.toml` always turns `std` on, so this needs a change of the manifest. A crate
   that supports builds without `std` opens it.
2. **The build as it is, and no thread ID left.** A transaction that only stores asks for the
   thread's ID for the first time inside its commit (`transaction.rs:79`,
   `kovan/src/guard.rs:1252`) when the thread's first `pin()` has panicked before for lack of an ID
   and the caller caught that: the state of D-1 in `../kovan/confirmed-bugs.md`. If there is still
   none, the retire panics.

How typical: the first needs a build that the manifest rules out today, and a panic in a
destructor. The second needs 65,536 thread IDs in use at once and a caller that catches the panic
and tries again.

### Root cause

Nothing in `transaction.rs:357-359` runs when a panic passes: the remaining entries are dropped,
which frees their values and leaves `version_lock` as the lock loop set it. `committed` is not set
yet (`transaction.rs:362`), so `Drop for Transaction` runs the rollback hooks.

### Reproduction

`repro/tests/test_bug2_panic_crosses_a_commit.rs`:

```
cd autospec/kovan-stm/repro
std_free/run.sh 20                                                          # the first way
cargo test --release --test test_bug2_panic_crosses_a_commit -- --nocapture # the second way
```

| Method | Reproduced |
|---|---|
| Public API, kovan without its `std` feature | 20/20 |
| Public API, every thread ID handed out | 20/20 |

The first is `a_destructor_that_panics_in_a_commit_leaves_no_lock_behind` in a private copy of
kovan-stm whose manifest leaves that feature out (`std_free/run.sh`; no source line changes). The
second is `a_commit_that_finds_no_thread_id_leaves_no_lock_behind` on the crate as it is; it hands
out every ID in a process of its own. Observed:

```
the transaction panicked; 63 of 128 variables can still be read
...
child: the transaction panicked: true
child: the transaction panicked: true
child: a later transaction read the variable: false
```

Expected: a transaction happens as a whole or not at all, and one that failed stops nobody after
it.

Controls: the first test passes in the build as it is (kovan catches the panic), 20 of 20;
`control_with_every_id_handed_out.rs`, the second test with one ID free, passes 20 of 20.

In the model: `MC_hunt_dtor_panic` ends with a set lock bit that belongs to no attempt (LockOwned,
11 states). A recorded run of the instrumented crate, kovan without `std`, takes the same
path (`traces/findings/panics-1.json`). With this panic allowed anywhere, Serializable and Opaque
still hold (`MC_rest_dtor_panic`): no transaction sees half of the one that panicked, because every
one that asks for its other variables meets a lock.

### Suggested fix

That of entry 1, not tested in the code: after the last unlock and with `committed` set, a panic
in a retire leaves nothing behind but the nodes not retired yet. Checked in the model
(`MC_repair_retire_last_panic`). The second way also closes with a fix of D-1.

### Supporting evidence

- Developer intent: a panic in the closure is meant to be survived; the locks are only taken in
  `commit`, and `Drop for Transaction` runs the rollback hooks for it. Nothing speaks of a panic
  inside the commit.
- Prior reports searched: as for entry 1. Nothing. `../kovan/confirmed-bugs.md` has the state that
  the second way starts from, not this consequence. The pull request's proof-coverage audit (a
  working document, not in the repository) names the first way among what no model covers (G12), by
  reading and with no run. It was found here before that list was known.
- Level: 0. The first way changes the manifest of a private copy, not its source.
- An earlier version of the second test let its thread end while no ID was free. The process then
  aborted in the thread's exit, which is D-5 of `../kovan/confirmed-bugs.md`, not this. The thread
  now waits for a free ID before it ends.
- Runs on 0.2.6: the same, 20 of 20 each.

---

## Entry 3: A variable used by transactions of two `Stm` engines loses stores, shows torn states, or keeps a lone transaction from ever committing

- **Finding ID**: STM-3 (F-6 in the pull request's proof-coverage audit)
- **Source**: MC (`spec/MC_hunt_engines_update.cfg`, `_snapshot.cfg`, `_stuck.cfg`); first seen in
  code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `lib.rs:31-45`, `lib.rs:182-185`, `var.rs:77-84`; the comparisons at
  `transaction.rs:195`, `301`, `343`

### Impact

Three things go wrong, none with an error: a store is lost although both transactions committed; a
transaction that committed has read one variable before and one after another transaction's
commit; a transaction with nobody beside it retries for good. Memory stays safe: the pointers and
the guards do not depend on the clock.

### Trigger scenario

1. A program has two engines: two `Stm::new()`, or one of its own beside the global `STM` that the
   free functions `atomically` and `try_atomically` use.
2. One variable is used by transactions of both. The types allow it: `TVar::new` takes no engine,
   and `Stm::tvar`, "a new transactional variable managed by this STM", returns the same type.
3. The engines' clocks differ. To the engine that is ahead, a store by the other one looks older
   than its own transactions. To the engine that is behind, a version of the other one is newer
   than its start time until its own clock gets there. Two commits can also give a variable the
   same version, and the check for a write in between then sees none.

How typical: a program with one engine never meets it. Two parts of a program that each make an
engine and share a variable, or a helper that calls the free functions on a variable of a private
engine, do.

### Root cause

A version is a number of one engine's clock (`transaction.rs:323-324`), and the variable does not
record which (`var.rs:24-33`). `load` compares it with the read version of the engine that asks
(`transaction.rs:195`), and `commit` compares versions to see a change (`transaction.rs:301`,
`343`).

### Reproduction

`repro/tests/test_bug3_two_engines.rs`, no source modification:

```
cd autospec/kovan-stm/repro && cargo test --release --no-fail-fast --test test_bug3_two_engines -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API, `a_store_is_not_lost` | 20/20 |
| Public API, `a_transaction_reads_one_state` | 20/20 |
| Public API, `a_transaction_reads_one_state_on_one_thread` | 20/20 |
| Public API, `a_transaction_that_runs_alone_commits` | 20/20 |

None depends on timing. The torn read, F-6, takes three steps: move one engine's clock with a
transaction on a variable of its own, start a transaction there and load `a`, then let the other
engine store `a` and `b` together, and load `b`. The second test does the store on another
thread, which it waits for; the third does it on the same one, so nothing runs beside it.
Observed:

```
1, then +1 beside a store of 100: 2
two variables stored together, read by a transaction that committed: (0, 1)
two variables stored together, read on the same thread by a transaction that committed: (0, 1)
the only transaction gave up after 1850366 attempts
```

Expected: 100 or 101; (0, 0) or (1, 1); the first attempt commits. `TVar` says "Concurrent access
is safe and managed by the STM" (`var.rs:71`).

Control (`control_one_engine.rs`): the same four schedules with one engine give 101, (1, 1), (1, 1)
and one attempt, 20 of 20.

In the model: `MC_hunt_engines_update` (NoLostUpdate, 31 states),
`MC_hunt_engines_snapshot` (Serializable, 29), `MC_hunt_engines_stuck` (AbortHasCause,
15). A recorded run takes the third path (`traces/findings/engines-1.json`). What does not
depend on the clock holds with two engines (`MC_rest_engines`): no lock is left, an aborted attempt
leaves no trace, no retired node is loaded, each is retired once.

### Suggested fix

A choice for the operator; nothing is changed in the crate. The first two were written as patches
and tried on a private copy (`repro/engines/run.sh`, its output: `repro/engines/results.txt`).
Neither patch is meant as the final text.

| Candidate | What changes for a caller | What it costs |
|---|---|---|
| 1. One clock for the process (recommended) | Nothing in the interface, and nothing for a program that is right today. Every mix of engines becomes right. | Nothing on a read. The commits of different engines move one shared word. |
| 2. A check that ties a variable to its engine | A transaction on a variable that another engine has used panics with a plain message. A program that shares a variable today stops there, also where it came to no harm. | 4 instructions a read (of about 253), 21 a transaction, one word a variable. |
| 3. A documented rule | A sentence to follow. The wrong results stay, and stay silent. | Nothing. |

**One clock** (`one_clock.patch`): a `static` in place of the field. `Stm` stays as it is for its
callers, `const fn new` included. A version then says when a commit was, whichever engine ran it.
The four tests above pass with it, and so do the 36 tests of the crate. In the model it is the
configuration with one engine, so every search in `summary.md` applies to it. It makes no
transaction retry that would not retry today: with one clock as with several, a version is newer
than a start time exactly when its commit moved the clock after that start. A read takes the
instructions it takes today, a transaction 3 fewer. What is lost: today the commits of two engines
do not meet, and with one clock they do, as all commits of one engine do today.
Eight threads that ran small transactions and nothing else, each on a variable and an engine of its
own, made 0.93 of the transactions they make today (the median of 10 rounds, on a machine that was
busy with other work; an earlier run gave 0.90). With one engine for all of them it is 0.90 today.

**A check** (`check.patch`): an engine takes a number at its first transaction (`new` is `const`,
so not earlier), a variable records the number of the first engine that uses it, and `load` and
`store` compare. All four tests then end with the message, and the 36 tests of the crate pass. A
transaction with one load goes from 720 to 745 instructions, one with eight loads from 2,450 to
2,503. A variable's allocation goes from 32 to 40 bytes (its fields added up, not measured). An
error in place of the panic would need a new variant of `StmError`, a public enum that programs
match on. A check only in builds with debug assertions (not tried) would cost a release build
nothing, and would show the mistake in tests alone.

**A documented rule** belongs on `TVar::new`, `Stm::new`, `Stm::tvar` and the free functions: a
variable is for the transactions of one engine.

Not proposed: the engine's number in the high bits of the version (too few are left for the
clock), and the engine as a type parameter of `TVar` (it breaks the interface).

### Supporting evidence

- Developer intent: `Stm::tvar` says "managed by this STM", which suggests that a variable was meant
  to belong to an engine. No assertion, test or document says so, and the crate's tests make every
  variable with the engine they use it with.
- Prior reports searched: as for entry 1. Nothing. The repository's own model has one engine. The
  pull request's proof-coverage audit (a working document, not in the repository) lists the torn
  read as F-6, by reading and with no run. It was found here before that list was known; the lost
  store and the transaction that never commits are not in it.
- Level: 0. The other engine's transaction runs in the middle of the first run of the closure, from
  start to end, on its own thread or on the same one: a schedule any two threads can have.
- Runs on 0.2.6: the same, 20 of 20 each.

---

## Entry 4: A transaction whose closure runs another transaction on a variable it reads never commits, and repeats the inner one for good

- **Finding ID**: STM-4
- **Source**: MC (`spec/MC_hunt_nested.cfg`, `spec/MC_hunt_nested_live.cfg`); first seen in code
  review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `lib.rs:115-180`

### Impact

The outer call to `atomically` never returns, with nobody else running, and the inner transaction
commits once for each attempt: a counter that should go up by one goes up without end.

### Trigger scenario

1. A closure loads a variable.
2. It calls a function that runs a transaction of its own and stores that variable. On its own
   that function is right.
3. The inner transaction commits at once. At its commit the outer one finds the variable changed
   since it read it, aborts, and runs its closure again, which runs the inner transaction again.

The order of 1 and 2 does not matter: a load after the inner commit finds a version above the outer
transaction's read version.

How typical: easy to write through a helper, and it shows at the first call, not under load. An
inner transaction on variables the outer one does not read works, so the mistake is not always
visible.

### Root cause

`try_atomically` keeps no state of the thread: it does not see that a transaction is under way and
starts one that has nothing to do with it (`lib.rs:124-137`). For the outer one the inner commit is
a conflicting commit like any other (`transaction.rs:195`, `301`, `343`), and the retry brings it
back every time.

### Reproduction

`repro/tests/test_bug4_transaction_in_a_closure.rs`, no source modification:

```
cd autospec/kovan-stm/repro && cargo test --release --test test_bug4_transaction_in_a_closure -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed:

```
the outer transaction gave up after 1344593 attempts, nobody beside it; calls counted: 1344592
```

Expected: one call, one count, and a return; or an error that says why not.

Control (`control_ends_of_a_transaction.rs`,
`a_transaction_in_a_closure_on_another_variable_does_not_disturb_the_outer_one`): both commit at
the first attempt, 20 of 20.

In the model: `MC_hunt_nested` (NoSelfDoom, 16 states) and `MC_hunt_nested_live`
(Terminates: the cycle is one attempt with its inner commit). A recorded run takes the same path
(`traces/findings/undone-1.json`). `MC_nested_apart` checks the harmless half.
With any inner transaction allowed every other invariant holds (`MC_rest_nested`).

### Suggested fix

Not tested; a choice for the operator.

- Documentation on `atomically`: a transaction inside a closure is independent, and must not store
  what the outer one reads; pass the `&mut Transaction` to the helper instead.
- A check that panics with a plain message when a closure starts a transaction. It needs a
  thread-local flag, and it breaks programs whose inner transactions are harmless.
- Joining the inner call to the outer transaction. That needs the outer `Transaction` in a
  thread-local, and it changes what an inner commit means.

### Supporting evidence

- Developer intent: none found. "nest" does not occur in `kovan-stm/`.
- Prior reports searched: as for entry 1. Nothing. The crate's tests and the repository's model have
  no transaction inside a closure.
- Level: 0.
- Runs on 0.2.6: the same, 20 of 20.

---

## Entry 5: A commit hook that panics drops the hooks after it, although the transaction has committed

- **Finding ID**: STM-5
- **Source**: Code Review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `transaction.rs:364-367`

### Impact

The transaction has committed, the hooks registered after the one that panicked never run, and the
caller gets the panic in place of the result, so it cannot tell that the transaction took effect.
No variable is left locked or wrong.

### Trigger scenario

1. A closure registers two commit hooks.
2. The transaction commits, and the first hook panics.
3. The second hook is dropped without having run. `atomically` unwinds.

How typical: hooks are there for I/O (`transaction.rs:140`), which fails. A hook that unwraps a
failed write is ordinary code; a program that registers more than one and survives the panic is
less so.

### Root cause

```rust
self.committed = true;                    // 362
for hook in post_commit_hooks { hook(); } // 365-367
```

The panic leaves the loop, and the vector's iterator drops the rest.

### Reproduction

`repro/tests/test_bug5_hook_that_panics.rs`, no source modification:

```
cd autospec/kovan-stm/repro && cargo test --release --test test_bug5_hook_that_panics -- --nocapture
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed:

```
committed; atomically returned: false
the transaction committed and its second hook never ran
```

Expected: `on_commit` says "Schedule a side-effect (I/O) to run ONLY if the transaction commits
successfully." It did.

Control (`control_ends_of_a_transaction.rs`, `commit_hooks_run_in_order_with_no_variable_locked`):
hooks that do not panic all run, in order, 20 of 20.

### Suggested fix

Not tested. Run the remaining hooks when one panics: a small guard that owns the iterator and goes
on in its `Drop`, so it works without `std` as well. A second panic during that unwinding aborts the
process, which is the rule of the language. Say in the documentation that a hook should not panic.

The sibling case, a rollback hook that panics while a panic of the closure unwinds
(`transaction.rs:113-124`), aborts the process by the same rule. By reading; not tested.

### Supporting evidence

- Developer intent: none found on hooks that panic.
- Prior reports searched: as for entry 1. Nothing.
- Level: 0. Not in the model, which has no panics of hooks.
- Runs on 0.2.6: the same, 20 of 20.
