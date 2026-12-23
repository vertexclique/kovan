# Confirmed defects: kovan core at 8eba37a (pull request #53)

Six defects. None is in a line pull request #53 changes, and all six reproduce the same way
on kovan 0.2.6 (`7355dc8`), the release the pull request is based on. Entries 1 to 5 are in
`kovan/src/guard.rs`, which the pull request does not touch, and are reproduced through
kovan's public API with no change to its source. Entry 6 is in `alloc_tid`
(`kovan/src/slot.rs:789-831`), a function of the file the pull request changes that the
pull request leaves as it was; the model checker found it, and it is reproduced with one
stop added to a private copy of the crate. The lines the pull request changes (the first
use: the table and the pages of `kovan/src/slot.rs`) have no confirmed defect; what was
checked there is in `summary.md`.

Setup of every reproduction: Linux 7.3.8 x86_64, rustc 1.100.0 (0ef1bc386 2026-11-09),
`--release`, the crate `autospec/kovan/repro` (its tests depend on `kovan` by path and use only
its public API). A test here asserts what kovan documents and fails on the defect. Tallies
of all runs: `repro/results/tally.txt`. Model-checking results: `spec/RESULTS.txt`; the
counterexamples, one line a step: `spec/counterexamples/`.

Entries 1, 4 and 5 start from a panic of `alloc_tid` that the caller catches; the function
is written to let it be caught (`kovan/src/slot.rs:804-813`). It panics when every one of
the 65,536 thread IDs is in use at once, and, by entry 6, also when every ID has been
handed out before and a claim loses a race. Entries 2 and 3 need a `Guard` stored in a
thread-local that is destroyed after kovan's own, which is safe code.

---

## Entry 1: After a pin() that panicked because every thread ID was in use, later guards on that thread protect nothing

- **Finding ID**: D-1
- **Source**: MC (`spec/MC_hunt_guard_exhaustion.cfg`, `spec/MC_hunt_guard_exhaustion_free.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan/src/guard.rs:631-643`

### Impact

A thread whose `pin()` panicked for lack of a thread ID, and whose caller caught the panic,
gets guards from every later `pin()` that reserve nothing. A value loaded through such a
guard is freed by another thread's retire while the guard is live, so the thread reads
freed memory through a `Shared` that safe code obtained. The thread does not recover: the
state lasts until the thread exits, even after IDs are available again.

### Trigger scenario

1. 65,536 thread IDs are in use: that many threads hold one at once, or IDs were kept for
   good by guards of late sections that were never dropped (documented, `guard.rs:80-82`).
2. One more thread calls `pin()` for the first time. `alloc_tid` panics
   ("kovan: exceeded maximum thread count (65536)"); the caller catches the panic.
3. The thread calls `pin()` again, at any later time, and loads a value through the guard.
4. Another thread replaces that value, retires it and flushes.
5. The value is freed while the guard of step 3 is live.

How typical: a process needs 65,536 threads alive in kovan at once, or as many leaked
late-section guards, and a caller that catches the panic and goes on using kovan on the
same thread. Thread pools and test harnesses catch panics routinely; the thread count is
rare.

### Root cause

`Handle::pin` raises the pin count before it enters the slot (`guard.rs:632-638`):

```rust
let count = self.pin_count.get();
self.pin_count.set(count + 1);
if count == 0 {
    self.enter();
}
```

The first `enter()` claims a thread ID (`slots()` at `guard.rs:276-291`, `tid()` at
`247-261`, `alloc_tid` at `slot.rs:789-831`), and the claim panics when no ID is left
(`slot.rs:809-813`). The count stays at 1 with no guard made. Every later `pin()` on the
thread reads a count above 0, takes itself for a nested pin, and enters nothing: the
thread has no ID, its slot was never activated, and a retirer's scan skips an inactive
slot (`guard.rs:1450-1453`). `pin_count` is lowered only by a guard's drop, and the count
of 1 belongs to no guard. The contract broken is the `Guard` documentation, `guard.rs:46-49`:
"While a Guard exists, the thread's reservation slot is active and publishes an epoch".

### Reproduction

`autospec/kovan/repro/tests/test_bug1_guard_after_caught_id_panic.rs`, no source modification:

```
cd autospec/kovan/repro && cargo test --release --no-fail-fast --test test_bug1_guard_after_caught_id_panic
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed (each of 20 runs on 8eba37a, and each of 20 on 0.2.6):

```
thread '...' panicked at kovan/src/slot.rs:809:13:
kovan: exceeded maximum thread count (65536)
...
the value was freed while the guard that loaded it was live
test a_guard_taken_after_a_caught_id_panic_holds_the_value_it_loaded ... FAILED
```

Expected: the second `pin()` either enters the slot or panics again; a guard it returns
holds what is loaded through it.

Control, reported separately: `tests/control_with_every_id_handed_out.rs` runs a thread
that holds an ID under the same conditions (every ID handed out, the same retire and
flush); its guard holds the value and its flush frees what it retired. 20 of 20 pass.

In the model: `MC_hunt_guard_exhaustion` reaches a state in which a thread holds a guard
and has no ID (`GuardImpliesActive`), a counterexample of 23 states.
`MC_hunt_guard_exhaustion_free` reaches a free under such a guard (`NoFreeUnderGuard`), 81
states: after the caught panic the thread's load claims an ID that another thread released
meanwhile, on a slot that is never activated, and the thread's own retire and flush free
the value its guard loaded. So the thread stays unprotected once IDs are available again.

### Suggested fix

Raise the count only once `enter()` has returned (the count is read only by `pin` and
`unpin`, and set by `cleanup`), so that a panic in the claim leaves it at 0. Not tested.

### Supporting evidence

- Developer intent: the panic is meant to be survivable. `slot.rs:804-805`: "CAS loop: only
  increment on success so the counter stays valid if the assert panics and is caught by
  catch_unwind."
- Prior reports searched: the repository's 4 issues (#50, #26, #23, #12), its 49 pull
  requests by keyword (pin count, panic, thread count, exhaust; among them #40, #41, #49,
  #51), the regression ledger `docs/REGRESSIONS.md` (R1, R2, R16, R17), comments and tests
  of `kovan/`. Nothing on a pin count left raised by a panic. Limit of the search: titles,
  bodies and the ledger, not review threads.
- Level: 0 (public API). No higher level was needed.
- An earlier version of the test did not reproduce (it passed): its 65,534 leaked
  late-section guards hold reservations at the epoch they pinned, which cover every value
  born at that epoch, so no value born then was ever freed and the test could not fail.
  `tests/common/mod.rs` now advances the epoch after the IDs are handed out and the tests
  make their values after that. The control above was added for the same reason.
- Logs: `repro/results/tally.txt`.

---

## Entry 2: A guard kept in a thread-local that outlives kovan's exit no longer protects what it loads

- **Finding ID**: D-2
- **Source**: MC (`spec/MC_hunt_guard_exit.cfg`, `spec/MC_hunt_guard_exit_free.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan/src/guard.rs:1827-1830`, `kovan/src/guard.rs:381-404`

### Impact

A `Guard` that a thread still holds when kovan's exit runs for that thread (the guard sits
in a thread-local that is destroyed later) goes on working as far as the type system is
concerned, and protects nothing. A value loaded through it in a later destructor is freed
by another thread's retire while the guard is live. The load also takes a thread ID that
is not given back unless the thread pins again, so each such thread can cost the process
one of its 65,536 IDs.

### Trigger scenario

1. A thread registers a thread-local before its first use of kovan, and stores a `Guard`
   in it (`pin()`), or stores a structure that owns one.
2. The thread ends. Thread-locals are destroyed in the reverse order of registration, so
   kovan's exit runs first, with the guard still live.
3. The destructor of the thread-local of step 1 loads a value through the guard.
4. Another thread replaces that value, retires it and flushes.
5. The value is freed while the guard is live.

How typical: no thread count and no panic is needed, only a guard that lives in a
thread-local registered before kovan's. Caches and per-thread contexts that hold a guard
for their lifetime have this shape. Whether a user does it is not known.

### Root cause

`Handle::cleanup` ends a section that is still live, on the stated ground that its guard
cannot be used (`guard.rs:1827-1830`):

```rust
// A guard still live here was never dropped (`mem::forget`): no
// code can use it any more, so its section ends here, and the
// destructors below run outside any section, as `leave`'s do.
self.pin_count.set(0);
```

A guard in a thread-local that is destroyed later was not forgotten, and code can use it.
`cleanup` leaves the slot, releases the ID and resets the cached epoch (`1835`, `1860`,
`1868-1870`). A load through the guard then takes the cold path (`guard.rs:371-375`), which
claims a new ID (`383`), marks the handle late (`255-257`) and stores an era on that ID's
slot (`402`), a slot that was never activated: its list word is INVPTR, which is what a
retirer's scan skips (`1450-1453`). Nothing ends that state: the pin count is 0, so the
drop of the guard does not leave or release anything (`437-445`).

### Reproduction

`autospec/kovan/repro/tests/test_bug2_guard_used_after_exit.rs`, no source modification:

```
cd autospec/kovan/repro && cargo test --release --no-fail-fast --test test_bug2_guard_used_after_exit
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed (each of 20 runs on 8eba37a, and each of 20 on 0.2.6):

```
the value was freed while the guard that loaded it was live
test a_guard_kept_past_the_exit_holds_the_value_it_loads ... FAILED
```

Expected: the guard holds what is loaded through it for as long as it exists.

Control, reported separately: `tests/control_a_guard_holds_its_value.rs`,
`a_pin_after_the_exit_holds_the_value_it_loaded`: a guard made by a `pin()` in the same
destructor (the documented case, `guard.rs:74-82`) holds the value. 20 of 20 pass.

In the model: `MC_hunt_guard_exit` reaches the state right after the exit, a guard held
and no ID (`GuardImpliesActive`), a counterexample of 42 states; `MC_hunt_guard_exit_free`
reaches a free under a held guard (`NoFreeUnderGuard`), 57 states.

### Suggested fix

An exit that finds a live guard does not end the section: it marks the handle late, so
the section ends, as a late section does, when its last guard drops. This also removes
entry 3. Not tested. It changes what a forgotten guard costs at exit (the ID stays taken),
which is already the documented cost of a forgotten late guard.

### Supporting evidence

- Developer intent: the comment quoted above states the assumption; the `Guard`
  documentation promises protection "While a Guard exists" (`guard.rs:46-49`) and documents
  pins after the exit as supported (`74-82`). No text says a guard must not outlive the
  exit, and `Guard` has no lifetime that would prevent it.
- Thread-local order: the pattern and its probe are in `repro/tests/common/mod.rs`
  (`after_exit`), which checks in each run that kovan's exit ran before the body.
- Prior reports searched: as in entry 1 (keywords: thread-local, destructor, exit, late).
  R16 and R17 of the ledger concern retires in thread-exit destructors, not guards.
- Level: 0 (public API).
- Logs: `repro/results/tally.txt`.

---

## Entry 3: Dropping a guard from before the thread's exit ends a section started after it, under its live guard

- **Finding ID**: D-3
- **Source**: MC (`spec/MC_hunt_guard_exit_late.cfg`, `spec/MC_hunt_guard_exit_late_free.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan/src/guard.rs:437-445`, `kovan/src/guard.rs:482-487`

### Impact

A section that a thread-local destructor starts after kovan's exit, which kovan documents
as protected, loses its reservation when the same thread drops a guard that it made
before the exit. The live guard of the late section then protects nothing: a value loaded
through it is freed by another thread's retire while it is live.

### Trigger scenario

1. As in entry 2, steps 1 and 2: a guard from before the exit is still held when kovan's
   exit runs.
2. A later destructor pins (a late section, guard B), and loads a value through B.
3. The guard from before the exit is dropped while B is live.
4. Another thread replaces the value, retires it and flushes.
5. The value is freed while B is live.

How typical: entry 2's setup plus a second, documented use of kovan in a destructor.

### Root cause

The exit set the pin count to 0 with the old guard live (entry 2). The late section's
`pin()` raises it to 1. The drop of the old guard cannot be told from the drop of the
late section's last guard: `unpin` reads a count of 1 and leaves (`guard.rs:437-441`), and
`leave` on a late handle ends the section as an exit does (`482-487`): the slot is left
and the ID released while guard B exists.

### Reproduction

`autospec/kovan/repro/tests/test_bug3_old_guard_drop_ends_late_section.rs`, no source
modification:

```
cd autospec/kovan/repro && cargo test --release --no-fail-fast --test test_bug3_old_guard_drop_ends_late_section
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed (each of 20 runs on 8eba37a, and each of 20 on 0.2.6):

```
the value was freed while the guard that loaded it was live
test a_section_after_the_exit_outlives_the_drop_of_a_guard_from_before_it ... FAILED
```

Expected: the late section lasts until its own last guard drops.

Control, reported separately: the same control as entry 2 (a late section with no older
guard). 20 of 20 pass.

In the model: `MC_hunt_guard_exit_late` checks only guards made after the exit, which
leaves entry 2 out, and reaches one that is held with its slot left and its ID released
(`PostExitGuardActive`), a counterexample of 66 states with one thread.
`MC_hunt_guard_exit_late_free` reaches the free under it (`NoFreeUnderPostExitGuard`), 113
states; its search is narrowed so that the retiring thread starts once the other holds
its guard, which is sound for finding a violation.

### Suggested fix

The fix suggested for entry 2 (the exit keeps the count and marks the handle late) makes
the count right again, so the old guard's drop is a nested drop. Not tested.

### Supporting evidence

- Developer intent: "A pin after the thread's exit ... its guard protects what it loads as
  any other does" (`guard.rs:76-78`).
- Prior reports searched: as in entry 2.
- Level: 0 (public API).
- Logs: `repro/results/tally.txt`.

---

## Entry 4: After a flush() that panicked because every thread ID was in use, later flushes on that thread do nothing

- **Finding ID**: D-4
- **Source**: Code Review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan/src/guard.rs:1784-1785`

### Impact

A thread whose `flush()` panicked for lack of a thread ID, and whose caller caught the
panic, cannot flush any more: every later `flush()` returns at once and the values the
thread retired stay held, with their memory, until the thread exits. `flush()` documents
that it returns holding no retired value. Memory is retained, nothing is freed early.

### Trigger scenario

1. Every thread ID is in use (entry 1, step 1).
2. A thread with no ID retires a value. The retire panics in its claim of an ID (the
   value is already in the thread's batch); the caller catches the panic.
3. The thread calls `flush()`. It panics the same way; the caller catches it.
4. IDs become available again. The thread calls `flush()`: it returns and the thread
   still holds the value.

How typical: as entry 1, with two caught panics on the same thread.

### Root cause

`flush` marks the handle as reclaiming and then claims the ID (`guard.rs:1784-1785`):

```rust
self.in_reclaim.set(true);
let tid = self.tid();
```

A panic in `tid()` leaves `in_reclaim` set. Every later `flush()` returns at the check
meant for re-entrant calls from destructors (`1781-1783`). The flag is cleared only at the
end of a flush or by the thread's exit.

### Reproduction

`autospec/kovan/repro/tests/test_bug4_flush_after_caught_id_panic.rs`, no source modification:

```
cd autospec/kovan/repro && cargo test --release --no-fail-fast --test test_bug4_flush_after_caught_id_panic
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed (each of 20 runs on 8eba37a, and each of 20 on 0.2.6):

```
thread '...' panicked at kovan/src/slot.rs:809:13:
kovan: exceeded maximum thread count (65536)
thread '...' panicked at kovan/src/slot.rs:809:13:
kovan: exceeded maximum thread count (65536)
flush returned and the thread still holds the value it retired
test a_flush_after_a_caught_id_panic_frees_what_the_thread_retired ... FAILED
```

Expected: once an ID is available, `flush()` submits and frees what the thread retired.

Control, reported separately: `tests/control_a_guard_holds_its_value.rs`,
`a_flush_frees_what_a_thread_that_never_pinned_retired`, and the flush of
`tests/control_with_every_id_handed_out.rs`. 20 of 20 pass each.

Not in the model: `in_reclaim` is left out of it (`modeling-brief.md`, 3.2).

### Suggested fix

Claim the ID before setting `in_reclaim`. Not tested.

### Supporting evidence

- Developer intent: the `flush` documentation (`guard.rs:2193-2209`) and the comment at
  `1768-1772`, which expects a thread with a batch and no ID to be able to claim one.
- Prior reports searched: as in entry 1 (keywords: flush, in_reclaim, panic).
- Level: 0 (public API).
- Logs: `repro/results/tally.txt`.

---

## Entry 5: A thread that retired a value while every thread ID was in use aborts the process when it exits

- **Finding ID**: D-5
- **Source**: MC (`spec/MC_hunt_exit_exhaustion.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan/src/guard.rs:1821-1823`

### Impact

The process is aborted (`fatal runtime error: thread local panicked on drop, aborting`,
status 134) when a thread exits that holds a retired value and no thread ID while every
ID is in use. The panic that reports the exhaustion is catchable everywhere else; here it
is raised inside a thread-local destructor, where it cannot be caught.

### Trigger scenario

1. Every thread ID is in use (entry 1, step 1).
2. A thread with no ID retires a value. The retire panics in its claim of an ID, after the
   value went into the thread's batch; the caller catches the panic.
3. The thread ends. Its exit claims an ID to submit the batch, and panics.
4. The process aborts.

A thread in the state of entry 1 that retires a value reaches the same abort: an earlier
run of `spec/MC_hunt_guard_exhaustion_free.cfg` that still checked `NoAbort` stopped at it
(the configuration no longer checks it, so that it reaches the free of entry 1).

How typical: as entry 1, and the thread only has to end.

### Root cause

`Handle::cleanup` claims an ID for a thread that has a batch and none
(`guard.rs:1821-1823`):

```rust
if self.tid.get().is_none() && !self.batch_first.get().is_null() {
    self.claim_tid();
}
```

`cleanup` runs from the destructor of kovan's exit sentinel (`guard.rs:1931-1935`).
`claim_tid` panics when no ID is left (`slot.rs:809-813`), and a panic in a thread-local
destructor aborts the process.

### Reproduction

`autospec/kovan/repro/tests/test_bug5_exit_aborts_at_id_exhaustion.rs`, no source modification.
The test runs the scenario in a child process and asserts that the child ends normally:

```
cd autospec/kovan/repro && cargo test --release --no-fail-fast --test test_bug5_exit_aborts_at_id_exhaustion
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 |

Observed (each of 20 runs on 8eba37a, and each of 20 on 0.2.6):

```
the process ended with ExitStatus(unix_wait_status(134)); the end of its stderr, last line first: [
    "fatal runtime error: thread local panicked on drop, aborting",
    "kovan: exceeded maximum thread count (65536)",
    "thread '<unnamed>' (...) panicked at kovan/src/slot.rs:809:13:",
    "child: the retire panicked and was caught: true",
]
test the_exit_of_a_thread_that_retired_without_an_id_does_not_end_the_process ... FAILED
```

Expected: the thread exits; at worst its batch stays unfreed, with a message.

In the model: `MC_hunt_exit_exhaustion` reaches a panic inside the exit (`NoAbort`), a
counterexample of 33 states, through the same caught panic of the retire.

### Suggested fix

In the exit, do not claim when no ID is left: leave the batch unfreed (a bounded leak of
one thread's batch) and say so, or document the abort. Not tested. Which of the two is the
maintainer's decision.

### Supporting evidence

- Developer intent: `guard.rs:1817-1820`, "Without an ID its batch would be dropped with
  the handle, unfreed": the claim exists to avoid a leak; the exhaustion case is not
  mentioned.
- Prior reports searched: as in entry 1 (keywords: abort, panicked on drop, exit).
- Level: 0 (public API).
- Logs: `repro/results/tally.txt`.

---

## Entry 6: Once every thread ID has been handed out, a claim can panic "exceeded maximum thread count" while an ID is free

- **Finding ID**: D-6
- **Source**: MC (`spec/MC_hunt_id_stale.cfg`); the model checker found it, as a violation of `NoPanic` in a configuration with as many IDs as threads that was expected to pass
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan/src/slot.rs:789-813`

### Impact

A thread's first `pin()`, its first `retire`, or a `flush` that needs an ID panics with
"kovan: exceeded maximum thread count (65536)" while fewer than 65,536 threads hold an ID
and a released ID is there to take. The call fails where a second look would have found
the ID, and the message names a cause that is not the case. A caller that catches the
panic leaves the thread in the state of entry 1 (pin), entry 4 (flush) or entry 5 (retire,
then exit): those three therefore do not need 65,536 threads at one time, only a process
that has handed out all its IDs before, and this race.

### Trigger scenario

1. Over its life the process has handed out all 65,536 thread IDs: `next_tid` is at its
   maximum, where it stays. An ID is handed out fresh only when a claim finds no released
   one, so this takes about 65,536 threads holding an ID at one time, once.
2. Later, ID a is free and ID b is held. A thread starts its first use of kovan: it loads
   the word of released IDs and sees a.
3. Before that thread takes a, the holder of b exits (b is released), and after that a new
   thread claims an ID and takes a.
4. The first thread's `fetch_and` for a fails. It tries no bit its own load did not see,
   finds no ID that was never handed out, and panics. ID b has been free since step 3.

How typical: step 1 needs a process that reached the limit once. Step 3 has to fall between
two adjacent instructions of the claiming thread; a thread descheduled there is what makes
room for it.

### Root cause

`alloc_tid` makes one pass over the released IDs and then takes a fresh one
(`slot.rs:790-813`):

```rust
let handed_out = self.next_tid.load(Ordering::Acquire);
for (w, word) in self.released[..handed_out.div_ceil(64)].iter().enumerate() {
    let mut seen = word.load(Ordering::Relaxed);
    while seen != 0 {
        let bit = seen.isolate_lowest_one();
        seen ^= bit;
        if word.fetch_and(!bit, Ordering::Acquire) & bit != 0 {
            return w * 64 + bit.trailing_zeros() as usize;
        }
    }
}
loop {
    let current = self.next_tid.load(Ordering::Relaxed);
    let page_idx = current >> PAGE_SHIFT;
    assert!(page_idx < MAX_PAGES, "kovan: exceeded maximum thread count ({})", ...);
```

The single pass is deliberate, for a bound on the claim's steps (`slot.rs:779-786`: "the
bits it tries come from its own load of the word, never from a reload", "An ID another
thread claims first is passed over"). A pass that comes up empty falls through to the
fresh IDs, which is right while there are fresh IDs. With none left, the function
concludes that the maximum is exceeded from a view of the released IDs that is out of
date: an ID released after the load of its word is never looked at. The first line of its
documentation is what does not hold then (`slot.rs:776-777`): "Allocate a thread ID: a
released one when there is one, else the next one never handed out."

### Reproduction

Two ways were tried.

`autospec/kovan/repro/gated/`: a private copy of the crate with one stop added to `alloc_tid`,
between the load of a word and the first `fetch_and` (`patch.py`: one line in `slot.rs`
and the module that holds the stop; nothing else changes). The test hands out every ID
through the public API, frees the lower of two, holds one claim at the stop after its
load, has the higher ID released and then the lower one taken by another thread, and lets
the claim go on. It also checks that an ID was free: a thread that pins right after gets
one.

```
cd autospec/kovan/repro/gated && ./run.sh 20
```

`autospec/kovan/repro/tests/test_bug6_claim_panics_with_ids_free.rs`: the unmodified crate
through its public API, as a stress: every ID handed out, two free, two threads at a time
pinning from short-lived threads for 120 seconds on one CPU.

| Method | Reproduced |
|---|---|
| Added stop (one line in a private copy of the crate) | 20/20 |
| Public API, unmodified (stress, one run of 120 s) | 0/1 |

Observed with the stop (each of 20 runs on 8eba37a, and each of 20 on 0.2.6):

```
thread '<unnamed>' panicked at .gated-work/kovan/src/slot.rs:810:13:
kovan: exceeded maximum thread count (65536)
a thread ID was free and the claim panicked: kovan: exceeded maximum thread count (65536)
```

Expected: the claim takes the ID that is free.

The stress run made 1,664,271 pins and none panicked: the unmodified crate was not seen
to do it. The window there is the few instructions between a load and a `fetch_and`.

Control, reported separately: `gated/tests/control_claim_with_the_id_untaken.rs`, the same
claim held at the same stop while the higher ID is released, with no thread taking the
lower one: the claim takes the ID it saw. 20 of 20 pass on each tree.

In the model: `MC_hunt_id_stale` (two threads, two IDs, each thread pins, exits, and pins
once more after its exit) reaches the panic (`NoPanic`), a counterexample of 96
states: the claim's load, the other thread's release of its own ID, the other thread's
claim of the ID the load saw, the failed `fetch_and`, the panic.

### Suggested fix

Do not conclude from one pass. When the pass took nothing and no ID is left that was never
handed out, pass over the released words again before panicking, a bounded number of times
or until a pass neither sees a released ID nor loses one. Not tested. Whether the claim may
then take more than one pass (it is documented wait-free with a bound) is the maintainer's
decision.

### Supporting evidence

- Developer intent: the documentation quoted above states both the promise ("a released
  one when there is one") and the single pass; nothing says what a pass that comes up
  empty means once `next_tid` is at its maximum.
- Prior reports searched: the repository's issues and pull requests for "exceeded maximum
  thread count", "alloc_tid", "released bitmap", "thread ID exhaustion", "TidClaim" (one
  hit, pull request #25, which introduced the bitmap of released IDs and says nothing of
  this case); the regression ledger `docs/REGRESSIONS.md`; the tests of `kovan/`. Limit of
  the search: titles, bodies and the ledger, not review threads.
- Level: the public API was tried first (the stress above) and did not reach the
  interleaving in 1,664,271 pins; the stop is the smallest change that makes it on purpose.
- The repository's own model of the claim (`proofs/tla/reclaim/Reclaim.tla`, `TidFresh`)
  asserts at this point that an ID is left (`assert ntid < MaxTid`) and bounds the steps of
  a claim (`LoopBounds`). Whether the code can arrive there with a released ID free is not
  a property it states. Not checked further.
- Logs: `repro/results/tally.txt`.

