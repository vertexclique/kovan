# Confirmed defects: kovan core

Nine defects, all fixed. The Specular check of pull request #53 (`8eba37a`) found the first
six, none of them in a line that pull request changes. The check of their fixes found
entries 7 and 8, and reading the exit for entry 8 found entry 9. All but entry 7 are in
kovan 0.2.6 (`7355dc8`); entry 7 was made by the first form of the fix of entry 5 and was
never released.

| Entry | | Fixed in | Regression tests | Holds in | Found in the code before by |
|---|---|---|---|---|---|
| 1 | D-1 | `1d063ea` | `id_exhaustion.rs`: `a_pin_that_found_no_id_leaves_the_thread_as_it_was` | `MC_hunt_guard_exhaustion`, `MC_hunt_guard_exhaustion_free` | `MC_seeded_pin_count_kept`, `MC_seeded_pin_count_kept_free` |
| 2 | D-2 | `1d063ea` | `guard_outlives_exit.rs`: `a_guard_kept_past_the_exit_holds_the_value_it_loads_there`, `a_value_loaded_before_the_exit_stays_allocated_after_it`, `the_exit_submits_what_a_thread_with_a_live_guard_retired`; `held.rs`: `the_exit_leaves_the_section_of_a_live_guard_in_place`, `the_exit_submits_the_batch_of_a_thread_whose_guard_is_live` | `MC_hunt_guard_exit`, `MC_hunt_guard_exit_retire` | `MC_seeded_exit_ends_section`, `MC_seeded_exit_ends_section_free` |
| 3 | D-3 | `1d063ea` | `guard_outlives_exit.rs`: `a_pin_after_the_exit_outlives_the_drop_of_a_guard_from_before_it`; `held.rs`: `a_pin_beside_a_guard_that_outlived_the_exit_shares_its_section` | `MC_hunt_guard_exit_late`, `MC_hunt_guard_exit` | `MC_seeded_exit_ends_section_late`, `MC_seeded_exit_ends_section_late_free` |
| 4 | D-4 | `1d063ea` | `id_exhaustion.rs`: `a_retire_and_a_flush_need_no_thread_id`, `a_thread_with_no_id_stamps_births_with_the_epoch_others_reached` | `MC_noid`, `MC_noid_late` | `MC_seeded_retire_claim_panics`, `MC_seeded_flush_claim_panics` |
| 5 | D-5 | `1d063ea` | `id_exhaustion.rs`: `a_thread_that_retired_exits_with_no_id_left`, `a_retire_after_the_exit_needs_no_thread_id` | `MC_hunt_exit_exhaustion`, `MC_noid`, `MC_noid_late` | `MC_seeded_exit_claim_panics` |
| 6 | D-6 | `a4fc2de` | `slot/tests/claim.rs`: `an_id_released_while_the_pass_lost_the_one_it_saw_is_claimed`, `a_pass_over_a_part_of_the_ids_does_not_end_the_claim`, `the_pass_repeats_while_other_threads_take_what_it_saw`, `a_claim_finds_an_id_whenever_one_is_free_in_its_word`, `with_every_id_in_use_the_claim_finds_none`, `released_ids_are_claimed_once_each` | `MC_hunt_id_stale`, `MC_hunt_id_shared`, `MC_hunt_id_apart` | `MC_seeded_one_pass_claim` |
| 7 | D-7 | `1d063ea` | `id_exhaustion.rs`: `an_id_claimed_inside_the_exit_is_given_back_by_it` | `MC_hunt_exit_noid_late` | `MC_seeded_exit_stays_owed` |
| 8 | D-8 | `1d063ea` | `guard_outlives_exit.rs`: `a_guard_a_destructor_of_the_exit_never_dropped_keeps_the_threads_id`; `id_exhaustion.rs`: `a_guard_forgotten_inside_the_exit_of_a_thread_with_no_id_keeps_its_section`; `held.rs`: `a_guard_a_destructor_of_the_exit_keeps_holds_its_section` | `MC_hunt_exit_forgotten`, `MC_hunt_exit_forgotten_free` | `MC_seeded_exit_drops_kept`, `MC_seeded_exit_drops_kept_id`, `MC_seeded_exit_drops_kept_free` |
| 9 | D-9 | `1d063ea` | `held.rs`: `a_last_guard_dropped_inside_a_flush_leaves_the_exit_to_its_end`, `a_last_guard_dropped_inside_a_retire_leaves_the_exit_to_its_end` | `MC_owed_exit`, `MC_owed_exit_beside` | `MC_seeded_exit_inside`, `MC_seeded_exit_inside_id` |

The tests are in `kovan/tests/` (`id_exhaustion.rs`, `guard_outlives_exit.rs`),
`kovan/src/guard/tests/held.rs` and `kovan/src/slot/tests/claim.rs`. "Holds in": the
configurations of `spec/` that model the code as it is (`20b660f`) and were searched to the
end with no violation. "Found in the code before by": the same configurations with what the
code did before switched on in the model. Both are in `spec/RESULTS.txt`, and the
counterexamples of the second, one line a step, in `spec/counterexamples/`.

Setup of every reproduction: Linux x86_64, rustc 1.100.0 (0ef1bc386 2026-11-09), `--release`,
the crate `autospec/kovan/repro` (its tests depend on `kovan` by path and use only its public
API). A test here asserts what kovan documents: it fails on the defect and passes on the code
as it is. All of them were run 20 times on `20b660f` and on 0.2.6, the stress of entry 6
aside (one run on `20b660f`), and entries 1 to 6 before that on `8eba37a`. Tallies of all
runs: `repro/results/tally.txt`.

Entries 1 to 6 below describe the code they were found in: line numbers are those of
`8eba37a`. Entries 1, 4 and 5 start from a panic of `alloc_tid` that the caller catches; the
function was written to let it be caught (`kovan/src/slot.rs:804-813`). It panicked when every
one of the 65,536 thread IDs was in use at once, and, by entry 6, also when every ID had been
handed out before and a claim lost a race. Entries 2 and 3 need a `Guard` stored in a
thread-local that is destroyed after kovan's own, which is safe code.

Documented, and not a defect: a guard that is never dropped past its thread's exit
(`mem::forget`) keeps its thread ID and its reservation for the rest of the process, and what
its thread retires after the exit is submitted in full batches of 64 or by a `flush()`; a last
partial batch is not. No step of that thread is left that could submit it. (`kovan::Guard`,
"A guard that outlives the thread's exit"; `CHANGELOG.md`, 0.2.7, "Changed behaviour".)

---

## Entry 1: After a pin() that panicked because every thread ID was in use, later guards on that thread protect nothing

- **Finding ID**: D-1
- **Source**: MC (now `spec/MC_seeded_pin_count_kept.cfg`, `spec/MC_seeded_pin_count_kept_free.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED, fixed in `1d063ea`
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

In the model of the code before: `MC_seeded_pin_count_kept` reaches a state in which a
thread holds a guard and has no ID (`GuardImpliesActive`).
`MC_seeded_pin_count_kept_free` reaches a free under such a guard (`NoFreeUnderGuard`):
after the caught panic the thread's load claims an ID that another thread released
meanwhile, on a slot that is never activated, and the thread's own retire and flush free
the value its guard loaded. So the thread stays unprotected once IDs are available again.

### Fix

`1d063ea`: the pin that finds no ID puts the count back to 0 before it panics
(`Handle::no_id`, `guard.rs:319-322` at `20b660f`), so the next pin is an outermost one and
claims again. The count is raised before the claim as it was: the common path does not
change. The reproduction passes on the fixed code, 20 of 20.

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
- **Source**: MC (now `spec/MC_seeded_exit_ends_section.cfg`, `spec/MC_seeded_exit_ends_section_free.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED, fixed in `1d063ea`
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

In the model of the code before: `MC_seeded_exit_ends_section` reaches the state right after
the exit, a guard held and no ID (`GuardImpliesActive`); `MC_seeded_exit_ends_section_free`
reaches a free under a held guard (`NoFreeUnderGuard`).

### Fix

`1d063ea`: an exit that finds a live guard leaves the section as it is (`Handle::exit_held`,
`guard.rs:2027-2030` at `20b660f`). It submits what the thread retired, as a flush inside a
section does, and marks the exit as owed (`late`); the drop of the thread's last guard runs
it (`leave_late`, `571-578`). A guard that is never dropped keeps its ID and its reservation
for the rest of the process, which is documented. The reproduction passes on the fixed code,
20 of 20.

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
- **Source**: MC (now `spec/MC_seeded_exit_ends_section_late.cfg`, `spec/MC_seeded_exit_ends_section_late_free.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED, fixed in `1d063ea`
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

In the model of the code before: `MC_seeded_exit_ends_section_late` checks only guards made
after the exit, which leaves entry 2 out, and reaches one that is held with its slot left
and its ID released (`PostExitGuardActive`), with one thread.
`MC_seeded_exit_ends_section_late_free` reaches the free under it
(`NoFreeUnderPostExitGuard`); its search is narrowed so that the retiring thread starts once
the other holds its guard, which is sound for finding a violation.

### Fix

`1d063ea`, with entry 2: the exit no longer sets the pin count to 0 under a live guard, so
the count is that of the guards the thread has. A pin after the exit is nested in the
section the older guard holds, and the older guard's drop is a nested drop. The
reproduction passes on the fixed code, 20 of 20.

### Supporting evidence

- Developer intent: "A pin after the thread's exit ... its guard protects what it loads as
  any other does" (`guard.rs:76-78`).
- Prior reports searched: as in entry 2.
- Level: 0 (public API).
- Logs: `repro/results/tally.txt`.

---

## Entry 4: After a flush() that panicked because every thread ID was in use, later flushes on that thread do nothing

- **Finding ID**: D-4
- **Source**: Code Review; since then in the model (`spec/MC_seeded_retire_claim_panics.cfg`, `spec/MC_seeded_flush_claim_panics.cfg`)
- **Novelty**: NEW
- **Status**: REPRODUCED, fixed in `1d063ea`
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

The test no longer asserts that the flush panicked, which was how the defect showed and not
what is wrong with it: it asserts that the later flush frees the value.

In the model of the code before: `MC_seeded_flush_claim_panics` reaches a flush that returns
with a retired value left on its thread (`FlushEmpties`), and
`MC_seeded_retire_claim_panics` a retire that panics (`OnlyPinPanics`). The model of the first
check had no `in_reclaim` and could not show either (`modeling-brief.md`, 3.2).

### Fix

`1d063ea`: a retire and a flush that find no ID do their work without one. The batch is
placed, its values are freed when no reservation holds them, and only the epoch advance is
left out, which needs the slots of an ID for the help it gives first
(`Handle::place_all`, `guard.rs:1916-1936` at `20b660f`; `enqueue_due`, `1311-1376`). The
flush claims before it raises `in_reclaim`. The thread's next values are stamped with the
epoch as the other threads have moved it (`refresh_birth`, `329-331`). The reproduction
passes on the fixed code, 20 of 20.

### Supporting evidence

- Developer intent: the `flush` documentation (`guard.rs:2193-2209`) and the comment at
  `1768-1772`, which expects a thread with a batch and no ID to be able to claim one.
- Prior reports searched: as in entry 1 (keywords: flush, in_reclaim, panic).
- Level: 0 (public API).
- Logs: `repro/results/tally.txt`.

---

## Entry 5: A thread that retired a value while every thread ID was in use aborts the process when it exits

- **Finding ID**: D-5
- **Source**: MC (now `spec/MC_seeded_exit_claim_panics.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED, fixed in `1d063ea`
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

A thread in the state of entry 1 that retires a value reaches the same abort.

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

In the model of the code before: `MC_seeded_exit_claim_panics` reaches a panic inside the
exit (`NoAbort`).

### Fix

`1d063ea`: an exit that finds no ID places its batch without one, as a flush does, and
neither panics nor leaves the batch unfreed (`Handle::exit_no_id`, `guard.rs:2042-2059` at
`20b660f`). The first form of this fix had the defect of entry 7. The reproduction passes on
the fixed code, 20 of 20.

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
- **Source**: MC (now `spec/MC_seeded_one_pass_claim.cfg`); the model checker found it, as a violation of `NoPanic` in a configuration with as many IDs as threads that was expected to pass
- **Novelty**: NEW
- **Status**: REPRODUCED, fixed in `a4fc2de`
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

In the model of the code before: `MC_seeded_one_pass_claim` (two threads, two IDs, each
thread pins, exits, and pins once more after its exit) reaches the panic (`NoPanic`): the
claim's load, the other thread's release of its own ID, the other thread's claim of the ID
the load saw, the failed `fetch_and`, the panic.

### Fix

`a4fc2de`: once `next_tid` is at its maximum the claim passes over every released word again
for as long as its last pass saw a released ID and lost it, and gives up after a pass that
loaded every word empty (`claim_reused`, `slot.rs:887-896` at `20b660f`). While an ID never
handed out is left the claim is as it was. (`20b660f` writes the claim of a bit so that it is
one instruction on x86-64; the atomic step is the same.) The gated reproduction passes on
the fixed code, 20 of 20.

What is left, as the code says at `claim_reused`: a pass over several words is not a
snapshot of them. A claim can still find none with an ID free when, within its last pass,
an ID is released behind it and other threads take every ID ahead of it. The model shows
that state with three threads and two IDs, a word each (`MC_hunt_id_words`: `NoIdMissed`
violated). With an ID for each of the three threads, a word each, no claim fails
(`MC_hunt_id_apart`), and with two IDs in one word a claim finds none only when none was free
at some moment of it (`MC_hunt_id_shared`); both were searched to the end. The crate has
65,536 IDs, and a claim comes here only when each was handed out before.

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
  a property it stated at `8eba37a`. Not checked further.
- Logs: `repro/results/tally.txt`.

---

## Entry 7: What a thread retires after an exit that got a thread ID while it placed a batch without one is never freed

- **Finding ID**: D-7
- **Source**: MC (`spec/MC_seeded_exit_stays_owed.cfg`), in the check of the first form of the fix of entry 5
- **Novelty**: NEW, and made by that fix. It was never released, and no earlier code has it
- **Status**: REPRODUCED on that form of the fix, fixed in `1d063ea`
- **Location**: `Handle::cleanup` in that form of the fix, quoted below

### Impact

A value that the thread retires from a thread-local destructor after such an exit is never
freed: it waits in the thread's batch for an exit that has already run. Memory is lost,
nothing is freed early. `CHANGELOG.md`, 0.2.1: "a value retired in a thread-local destructor
that runs after the thread's exit is freed".

### Trigger scenario

1. Every thread ID is in use (entry 1, step 1).
2. A thread with no ID retires a value and ends. Its exit finds no ID and places the value
   without one. No guard holds it, so the exit frees it and runs its destructor.
3. Another thread has given its ID back meanwhile. The destructor claims it: it pins, or it
   retires as many values as fill a batch.
4. The exit gives that ID back. A thread-local destructor that runs later retires a value.
5. The value is never freed.

How typical: as entry 5, and at that moment a release, and a destructor that calls kovan.

### Root cause

A claim made once kovan's exit has begun marks the handle as owing an exit (`late`), because
none will come by itself. The first form of the fix placed the batch without an ID and then
went on with an ID the destructor had claimed:

```rust
if self.tid.get().is_none() && !self.batch_first.get().is_null() {
    match self.global().try_alloc_tid() {
        Some(tid) => self.set_tid(tid),
        None => {
            self.in_reclaim.set(true);
            self.place_all(None);
            self.in_reclaim.set(false);
        }
    }
}
if let Some(tid) = self.tid.get() {
```

What follows leaves the slot, places what is left, gives the ID back and forgets it, and left
`late` set. A later retire asks whether the exit is over (`exited && !in_reclaim && !late`).
With `late` set the answer is no, so the value goes into the thread's own batch, which
nothing submits any more.

### Reproduction

`autospec/kovan/repro/tests/test_bug7_lost_after_an_exit_with_no_id.rs`, no source modification.
It runs in a child process, because the code before the fix of entry 5 ends the process here:

```
cd autospec/kovan/repro && cargo test --release --no-fail-fast --test test_bug7_lost_after_an_exit_with_no_id
```

| Method | Reproduced |
|---|---|
| Public API, on the first form of the fix | 20/20 |
| Public API, on 0.2.6 | not reached: this test and its control both end in the abort of entry 5 |

Observed (each of 20 runs on the first form of the fix):

```
what the thread retired after its exit was never freed
test what_a_thread_retires_after_an_exit_with_no_id_is_freed ... FAILED
```

Expected: the value is freed once its thread is over and other threads have flushed.

Control, reported separately: `control_with_a_destructor_that_claims_no_id` in the same file,
the same exit with a destructor that gives the IDs back and claims none. 20 of 20 pass on
that form of the fix. On the code as it is this test and its control pass, 20 of 20.

In the model of that form of the fix: `MC_seeded_exit_stays_owed` ends with a retired value
that is not freed (`NoLoss`).

### Fix

`1d063ea`: the exit clears the mark where it gives the ID back, since the exit it stood for is
done (`Handle::cleanup`, `guard.rs:2013-2015` at `20b660f`), and an exit that began with no ID
runs again when a destructor has claimed one (`exit_no_id`, `2042-2059`).

### Supporting evidence

- The regression test `an_id_claimed_inside_the_exit_is_given_back_by_it`
  (`kovan/tests/id_exhaustion.rs`) has the same exit.
- Prior reports searched: none, as the code was never released.
- Level: 0 (public API).
- Logs: `repro/results/tally.txt`.

---

## Entry 8: A guard that a destructor keeps during its thread's exit leaves the thread's later guards without a reservation

- **Finding ID**: D-8
- **Source**: MC (`spec/MC_seeded_exit_drops_kept.cfg`, `spec/MC_seeded_exit_drops_kept_free.cfg`), in the check of the fix of entries 1, 4 and 5
- **Novelty**: NEW
- **Status**: REPRODUCED, fixed in `1d063ea`
- **Location**: `kovan/src/guard.rs:1846-1870`

### Impact

The exit of a thread frees what the thread retired and runs the destructors. When one of
them pins and its guard is not dropped before the exit ends (it is stored in a thread-local,
or forgotten), the exit gives the thread's ID back all the same, and leaves the pin count
raised. Every pin that the thread makes after that, in a thread-local destructor, is taken
for a nested one and reserves nothing. A value loaded through such a guard is freed by
another thread's retire while the guard is live. The ID itself goes to a new thread with its
slot still active, so a retirer may hang a batch on a slot that no section reads.

### Trigger scenario

1. A thread retires a value whose destructor pins and keeps the guard.
2. The thread ends. kovan's exit frees the value and runs that destructor, then gives the
   thread's ID back.
3. A thread-local destructor that runs later pins and loads a value.
4. Another thread replaces that value, retires it and flushes.
5. The value is freed while the guard of step 3 is live.

How typical: no thread count and no panic is needed. A destructor that pins is common (one
that reads a kovan structure does it); one that keeps its guard past its own end is not.

### Root cause

`Handle::cleanup` sets the pin count to 0, places and frees what the thread holds, and then
gives the ID back without a look at what the destructors it ran have left
(`guard.rs:1846-1870`):

```rust
self.place_all(tid);
...
self.global().release_tid(tid);
...
self.tid.set(None);
```

With a guard live, the count is 1 and the thread has no ID. The next `pin()` reads a count
above 0 and enters nothing (`632-638`), as in entry 1.

### Reproduction

`autospec/kovan/repro/tests/test_bug8_guard_forgotten_in_the_exit.rs`, no source modification:

```
cd autospec/kovan/repro && cargo test --release --no-fail-fast --test test_bug8_guard_forgotten_in_the_exit
```

| Method | Reproduced |
|---|---|
| Public API, on 0.2.6 | 20/20 |
| Public API, on the first form of the fixes | 20/20 |

Observed (each of 20 runs on 0.2.6, and each of 20 on the first form of the fixes):

```
the value was freed while the guard that loaded it was live
test a_pin_after_an_exit_whose_destructor_forgot_a_guard_holds_the_value_it_loaded ... FAILED
```

Expected: a guard made after the exit holds what is loaded through it, whatever an earlier
destructor kept.

Control, reported separately: `control_with_a_destructor_that_drops_its_guard` in the same
file, the same exit with a destructor that drops its guard. 20 of 20 pass
on each tree. On the code as it is this test and its control pass, 20 of 20.

In the model of the code before: `MC_seeded_exit_drops_kept` reaches an ID that is given back
with its slot active (`SlotOwnerOnly`); `MC_seeded_exit_drops_kept_id` a thread that has ended
with an ID nobody gives back, the one that the kept guard's drop took to leave a slot
(`IdBack`); and `MC_seeded_exit_drops_kept_free` a free under the kept guard
(`NoFreeUnderGuard`), by the thread's own retire and flush.

### Fix

`1d063ea`: the exit looks at the pin count once its destructors have run. With a guard live it
keeps the ID and the section and stays owed, and the drop of the thread's last guard runs it
(`Handle::cleanup`, `guard.rs:1988-1997` at `20b660f`), as in entry 2.

### Supporting evidence

- Developer intent: the comment at `1848-1852` says that a destructor of the exit may pin and
  load, and that the ID is released only after it for that reason. It does not consider a
  guard that is still held then.
- Prior reports searched: as in entry 2.
- Level: 0 (public API).
- Logs: `repro/results/tally.txt`.

---

## Entry 9: A destructor that drops the last guard of a section after the exit runs the exit inside the flush that runs it

- **Finding ID**: D-9
- **Source**: Code Review, of the exit for the fix of entry 8; then in the model (`spec/MC_seeded_exit_inside.cfg`, `spec/MC_seeded_exit_inside_id.cfg`)
- **Novelty**: NEW
- **Status**: REPRODUCED: another thread gets the ID of a flush that is still running. No visible effect of it was produced. Fixed in `1d063ea`
- **Location**: `kovan/src/guard.rs:482-487`, `kovan/src/guard.rs:1792-1809`

### Impact

A flush goes on with a thread ID it no longer has. It uses that ID for one thing: the helper
slots in which an advance of the epoch first helps a thread whose load is in the slow path.
Another thread may have the ID by then, and the two would work in the same helper slots. What
follows from that was not produced: it needs a thread in the slow path at that moment, and
the model leaves the slow path out.

### Trigger scenario

1. A thread-local destructor that runs after the exit pins, retires a value whose destructor
   drops that guard, the thread's last, and calls `flush()` while the guard is live.
2. The flush frees the value. Its destructor drops the guard, and the drop ends the section
   as an exit does: the ID is given back.
3. Another thread claims that ID.
4. The flush goes on. When that destructor, or another it runs, has pinned and retired more,
   it places that too and advances the epoch with the ID of step 2.

How typical: a value that owns a guard of the thread that frees it, freed by a flush in a
section after the exit. Not known in any use of the crate.

### Root cause

`leave` ran the exit for a section that started after it wherever the drop happened
(`guard.rs:482-487`):

```rust
if self.late.get() {
    self.late.set(false);
    self.cleanup();
    return;
}
```

`flush` hands the thread's ID to `place_all` (`1785-1786`), whose loop frees and goes on with it
(`1792-1809`): `drain_free_list` runs the destructors, and the next pass calls
`increment_era(tid)`.

### Reproduction

`autospec/kovan/repro/tests/test_bug9_exit_inside_a_flush.rs`, no source modification:

```
cd autospec/kovan/repro && cargo test --release --no-fail-fast --test test_bug9_exit_inside_a_flush
```

Every ID but the flushing thread's is in use, so a pin on another thread finds one only when
the flushing thread has given its own back. The destructor drops the guard and then has
another thread pin.

| Method | Reproduced |
|---|---|
| Public API, the ID of a running flush given to another thread, on 0.2.6 | 20/20 |
| A visible effect of it | not tried |

Observed (each of 20 runs on 0.2.6):

```
another thread got the ID of a flush that was still running
test a_flush_keeps_its_thread_id_when_a_destructor_drops_the_last_guard ... FAILED
```

Expected: the ID is the flush's until the flush returns, so that pin finds none.

Control, reported separately: `control_with_another_guard_of_the_thread` in the same file, the
same with a second guard of the thread live, so the destructor's drop is not the last.
20 of 20 pass. On the code as it is this test and its control pass, 20 of 20.

In the model of the code before: `MC_seeded_exit_inside` reaches an exit that starts inside a
reclamation of its own handle (`ExitOutside`), and `MC_seeded_exit_inside_id` a flush that
advances the epoch in the slots of an ID that is no longer its thread's (`AdvanceHasId`).

Its counterexample (`spec/counterexamples/MC_seeded_exit_inside_id.txt`): `t2` keeps a guard past
its exit, retires a value, flushes, retires another and flushes again. The second flush frees
that other value, whose destructor drops the guard; the exit runs there and gives ID 0 back
(`cu_settle`). The destructor pins: `t1` claims ID 0 first, and `t2` gets ID 1. It retires one
more value. Back in the flush, `place_all` places that value and is about to advance the epoch
with ID 0, which is `t1`'s.

### Fix

`1d063ea`: a drop inside a reclamation of its own thread only leaves the slot, and the flush or
the retire which that reclamation belongs to runs the owed exit as its last step
(`Handle::leave_late`, `guard.rs:571-578` at `20b660f`; `exit_if_owed`, `586-597`).

### Supporting evidence

- The regression tests `a_last_guard_dropped_inside_a_flush_leaves_the_exit_to_its_end` and
  `a_last_guard_dropped_inside_a_retire_leaves_the_exit_to_its_end`
  (`kovan/src/guard/tests/held.rs`) read the handle's state inside the destructor and after it.
- Prior reports searched: as in entry 2.
- Level: 0 (public API) for the ID, none for an effect.
- Logs: `repro/results/tally.txt`.
