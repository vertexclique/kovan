# Confirmed defects: kovan-map at db65b61 (pull request #54)

Thirteen defects. `kovan-map/src` is byte for byte the same here and in kovan 0.2.6 (`7355dc8`), so
none comes from pull request #53 or #54, and all were run on both trees with the same outcome.
Twelve are reproduced through the crates' public API with no change to their source. Entry 11 is a
matter of the language's memory order: it is reproduced under Miri, with one stop added to a private
copy of the crate, and x86-64, ARMv8, RISC-V and POWER forbid its outcome.

Two of them were also found by this pull request's proof-coverage audit, by reading: entry 2 is its
F-7 and entry 13 its F-4.

| Entry | Map | What goes wrong | The fix, checked in the model |
|---|---|---|---|
| 1 | chained | a value is freed while `get_or_insert` clones it | yes |
| 2 | chained | `len` and `is_empty` leave out an entry after a clone that panicked | yes |
| 3 | chained | safe code reads a value back as a type it is not | not a matter for the model |
| 4 | hopscotch | a destructor that writes to the map hangs its thread, in a claim that lost | no |
| 5 | hopscotch | the same, in a shrink that does not fit | no |
| 6 | chained | a destructor that clears the map hangs its thread, in a clear or a resize | no |
| 7 | both | the resize latch stays taken after a `pin()` that panicked | no |
| 8 | hopscotch | the 33rd key of one hash doubles the table until memory ends | needs a decision |
| 9 | both | a grow asked for late shrinks the table | yes |
| 10 | hopscotch | an insert waits for the closure of a `compute` of another home | yes |
| 11 | hopscotch | a `get` may miss a key that is there, by the rules of the language | under Miri |
| 12 | both | a capacity above 2^63 gives a map of 64 buckets | no |
| 13 | hopscotch | during a `clear` a walk yields a key that `get` no longer finds | yes |

Setup of every reproduction: Linux 7.3.8 x86_64, rustc 1.100.0 (0ef1bc386 2026-11-09), `--release`,
the crate `autospec/kovan-map/repro` (it depends on `kovan` and `kovan-map` by path). A test asserts
what the crate documents and fails on the defect. A test whose name starts with `control_` is the same
program without the trigger, and passes. Tallies of all runs: `repro/results/tally.txt`.
Model-checking results: `spec/RESULTS.txt`; the counterexamples, one line a step:
`spec/counterexamples/`.

No suggested fix was tried in the crate itself. "Checked in the model" means that the model with that fix
was searched to its end within the bounds of the configuration the entry names, with no error. "Under
Miri" (entry 11) means that a private copy with the fix ran under Miri, where the failure no longer came.

Prior reports were searched for every entry in the repository's 4 issues and 50 pull requests (titles
and bodies, not review threads), `docs/REGRESSIONS.md`, `CHANGELOG.md`, the commit subjects, and the
comments and tests of the crate.

---

## Entry 1: get_or_insert clones the value of the node it linked while its guard may not protect that node

- **Finding ID**: D-1
- **Source**: MC (`spec/chained/MC_hunt_own_node.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hashmap.rs:386-398`, `kovan-map/src/hashmap/walk.rs:95-118`

### Impact

`HashMap::get_or_insert` runs `V::clone` on a value that another thread may free meanwhile. The clone then
reads what is no longer a value, in a program without `unsafe`.

### Trigger scenario

1. A thread calls `get_or_insert` with an absent key. The chain of the key ends in a node that another
   thread has marked deleted and has not unlinked yet.
2. The walk of the call unlinks that node and retires it, and this retire advances the epoch. A thread's
   first retire does, every 128th does, and one that submits a batch does.
3. The call links its own node and starts to clone the value.
4. Another thread removes the key, retires the node, and submits what it retired (a flush, its exit, or
   its 64th retire).
5. The node is freed while the clone reads it.

How typical: the window is one clone of the value, longer for a value that allocates. A busy thread
advances the epoch in 1 of 128 retires, and the key has to be removed right after it was inserted.

### Root cause

```rust
Ok(_) => {
    // SAFETY: this call allocated and linked it under `guard`, which
    // keeps it from being freed.
    let answer = on_insert(unsafe { &(*node).value });
```

A guard covers a node whose birth epoch is no later than the epoch its thread published last
(`kovan/src/slot.rs:446-448`). A load through the guard publishes the current epoch when it has moved
(`kovan/src/guard.rs:344-377`). A retire and an allocation publish nothing, but a retire that advances
the epoch makes the thread's next allocations nodes of the new epoch (`kovan/src/guard.rs:1267-1276`).
When the node the walk unlinks is the last of its chain, the walk ends without another load. The node
the call then allocates is born after the epoch its guard publishes, so the guard does not cover it.

The same method of the hopscotch map is not affected: each of its attempts loads the table through its
guard after the pin, retires nothing before it makes its entry, and that load publishes the epoch.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug1_get_or_insert_reads_a_freed_node.rs`, no source modification:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug1_get_or_insert_reads_a_freed_node
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed:

```
the value was freed while the get_or_insert that linked it was cloning it
```

Expected: the value lives until the clone has returned. Control: the thread of the call has retired a node of
another map before, so the retire in its walk advances no epoch; the value lives (20/20 on this tree, 20/20 on kovan
0.2.6). In the model: `NoUnprotectedRead` fails after 29 states; with a retire that advances no epoch
(`MC_hunt_own_node_still.cfg`) it holds.

### Suggested fix

Not tested in the code. Clone the answer once, before the first attempt to link the node, as `compute`
does. The node is then never read after it is linked. For callers: a call that loses the race for the key
has made one clone that it drops, and a clone that panics leaves the key absent. This repairs entry 2 too.
Checked in the model: `spec/chained/MC_fix_own_node.cfg`, with epochs that move and clones that panic.

### Supporting evidence

- Developer intent: the comment above states that the guard keeps the node. `kovan::Guard` documents
  that for a node that was reachable when it was loaded through the guard, and this node is not loaded.
- Prior reports: none. The code came with pull request #24 (`0f88841`, release 0.1.21).
- Counterexample: `spec/counterexamples/chained-MC_hunt_own_node.txt`.

## Entry 2: After a clone that panics in get_or_insert, len and is_empty leave out an entry the map holds

- **Finding ID**: D-2. The proof-coverage audit lists the same defect as F-7.
- **Source**: MC (`spec/chained/MC_hunt_clone_panic.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hashmap.rs:395-399`

### Impact

The map holds an entry its count does not. `len()` is one short, and `is_empty()` is true for a map of one
entry. The load factor is computed from the same count. The next resize or `clear` counts anew.

### Trigger scenario

1. A thread calls `get_or_insert` with an absent key.
2. The node is linked. `V::clone`, for the answer, panics.
3. The caller catches the panic and goes on using the map.

How typical: a clone panics when it runs out of a resource it checks for, or by a bug of the value type.

### Root cause

`claim` links the node, runs `on_insert` (the clone) and then calls `landed`, which counts the entry
(`hashmap.rs:386-400`, `463-471`). A panic of the clone leaves between the two. The entry stays: it was
linked, and other threads may have read it.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug2_len_after_a_clone_that_panics.rs`, no source modification:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug2_len_after_a_clone_that_panics
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed: `(len, is_empty)` is `(0, true)` and a walk yields one entry. Expected: `(1, false)`. Control: the
hopscotch map, which counts the entry before it clones the value (20/20 on this tree, 20/20 on kovan 0.2.6). In the
model: `CountExact` fails after 7 states.

### Suggested fix

Not tested in the code. Two ways, with what each changes for callers:

- **Clone before the link (recommended)**, the fix of entry 1: after a panicking clone the key is absent. It
  repairs both entries. Checked in the model: `spec/chained/MC_fix_own_node.cfg`.
- Count, then clone: after a panicking clone the key is present and counted, as in the hopscotch map. It
  leaves entry 1.

### Supporting evidence

- Developer intent: `HashMap::len` is documented as "exact in quiescence" (`hashmap.rs:206-210`).
- Prior reports: none in the repository. R13 of the ledger (pull request #41) is a clone that panics inside a
  resize. The code came with pull request #24 (`0f88841`, release 0.1.21).
- Counterexample: `spec/counterexamples/chained-MC_hunt_clone_panic.txt`.

## Entry 3: HashMap is covariant in K and V, so safe code can read a value back as a type it is not

- **Finding ID**: D-3
- **Source**: code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hashmap.rs:110-121`

### Impact

Safe code can store a value of one type and read it as another. In the reproduction a program without
`unsafe` ends up with a `&'static str` that points into a `String` it has freed.

### Trigger scenario

1. A map holds functions that take any string: `HashMap<u32, for<'a> fn(&'a str)>`.
2. A `&` to it is passed where a map of functions that take a `&'static str` is expected. The compiler
   allows it.
3. A function that keeps its `&'static str` is inserted through that reference.
4. It is read back through the first map, called with a short-lived string, and keeps it.

How typical: rare in programs written on purpose. It takes a map whose key or value type has a lifetime
in it and a place that expects the other type.

### Root cause

The table is type-erased (`Atomic<TableHeader>`), so the only field that names `K` and `V` is
`_marker: PhantomData<(K, V)>`, which makes the map covariant in both. A type that takes values through a
shared reference has to be invariant, as `Mutex<T>` and `Cell<T>` are.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug3_value_type_narrowed_through_a_shared_map.rs`, no source
modification. The file sits behind the feature `variance`, because a fixed map makes it a compile error. The
`compile_fail` test in `repro/src/lib.rs` is the regression test: the program has to be refused.

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --features variance --test test_bug3_value_type_narrowed_through_a_shared_map
cd autospec/kovan-map/repro && cargo test --release --doc
```

| Method | Reproduced |
|---|---|
| Public API, the program | 20/20 on this tree, 20/20 on kovan 0.2.6 |
| Public API, the `compile_fail` test | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed:

```
safe code holds a &'static str into the memory of a freed String
```

Expected: the compiler refuses the conversion. Control: the same program with `HopscotchMap` is refused
(20/20 on this tree, 20/20 on kovan 0.2.6). Its table holds `kovan::Atomic`, whose marker is `PhantomData<*mut T>`.

### Suggested fix

Not tested. `PhantomData<(K, V, fn(K, V))>`: the function type makes the marker invariant and changes no
automatic trait (`UnwindSafe`, `RefUnwindSafe`; `Send` and `Sync` are written out). For callers: a program that
relies on the conversion stops compiling, also one that only reads through the converted reference, which is
sound.

### Supporting evidence

- Developer intent: nothing in the crate mentions variance.
- Prior reports: none. Pull request #41 corrected the map's `Send` and `Sync` bounds (R9). The marker is from
  pull request #13 (`c1fb3d0`).

## Entry 4: A claim that loses drops its key and value under the home guard

- **Finding ID**: D-4
- **Source**: code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hopscotch/displace.rs:45-47`; related, by review only:
  `kovan-map/src/hopscotch/table.rs:684`

### Impact

A destructor of a value (or a key) that writes to the map it was in waits for a guard its own thread holds.
The call never returns, and every later writer of that home, every resize and every `clear` waits with it.

### Trigger scenario

1. A thread calls `insert_if_absent` or `get_or_insert` on the hopscotch map with an absent key.
2. Before it takes the home guard, another thread inserts the key.
3. The call finds the key under the guard and drops its own key and value there.
4. The destructor of the value removes or inserts a key of the same home.

How typical: it takes a value whose destructor writes to the map (a registry entry that removes itself or a
sibling) and a race of two claims of one key.

### Root cause

`try_insert` returns `InsertResult::Exists(..)` with `pending` still in scope, so its key and value are dropped
inside `try_insert`, before `insert_impl` drops the guard (`hopscotch.rs:354-362`):

```rust
if only_if_absent {
    return InsertResult::Exists(found.value.clone());
}
```

`hopscotch.rs:250-251` states what the lock order rests on: "a guard holder never waits for anything". A
destructor is user code and may wait. `replace_held` retires the replaced entry under the same guard
(`table.rs:684`); a retire may run destructors of values retired earlier. That second place was not reproduced.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug4_losing_claim_drops_its_value_under_the_home_guard.rs`, no source
modification:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug4_losing_claim_drops_its_value_under_the_home_guard
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed:

```
after 5s: the losing claim returned: false; another key of its home can be inserted: false
```

Expected: both return at once. Controls: the chained map, and a value whose destructor writes nothing
(20/20 on this tree, 20/20 on kovan 0.2.6).

### Suggested fix

Not tested. Hand the unused key and value back to the caller (`Exists(existing, pending)`), which drops them
after the guard, and move the retire of `replace_held` past the guard's release the same way
(`remove_where` already does so, `conditional.rs:339-342`). For callers nothing changes.

### Supporting evidence

- Developer intent: the comment quoted above. `insert_if_absent` documents that a losing call "drops its own key
  and value, once", not where, and nothing says that a destructor must not write to the map.
- Prior reports: none. Pull request #25 and R2, R22, R23 of the ledger are about destructors that call kovan
  itself. The code came with pull request #24 (`0f88841`, release 0.1.21).

## Entry 5: A shrink that does not fit drops its copies under every home guard

- **Finding ID**: D-5
- **Source**: code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hopscotch/resize.rs:149`; related, by review only: `resize.rs:165`,
  `resize.rs:217-228`, `kovan-map/src/hopscotch.rs:511`

### Impact

As entry 4, for the whole map: the thread waits for itself with the latch and every home guard taken, so no
other thread can write to the map again. Readers go on.

### Trigger scenario

1. A `remove` takes the hopscotch map below a quarter of its capacity, and asks for a table of half the size.
2. The entries that are left do not fit there: the copy displaces nothing, and one of them finds the 32 slots of
   its home taken.
3. The resize drops the new table with the clones it made. The destructor of a clone writes to the map.

How typical: it takes a value whose destructor writes to the map, and 32 full slots in a row in a table that
is less than half full. With a hash that spreads, that is rare; with a weak hash it is not.

### Root cause

`try_resize` holds the latch and every home guard of the old table from `hold_writers` on, and frees the
half-filled table in its loop (`resize.rs:145-153`):

```rust
undo.new = core::ptr::null_mut();
// The unpublished new table's destructor frees its cloned entries.
unsafe { drop_node(new_table) };
```

Three more places run user code or a retire under the same guards: the retire of the replaced table
(`resize.rs:165`), the undo of a clone that panicked (`resize.rs:217-228`), and the retires of `clear`
(`hopscotch.rs:511`). They were read, not reproduced: kovan runs the destructors of what a `clear` retires when
the guard of the `clear` is dropped, after the latch, and a control shows that.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug5_hopscotch_destructors_under_every_guard.rs`, no source modification:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug5_hopscotch_destructors_under_every_guard
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed:

```
after 5s: the remove returned: false; another remove returns: false
```

Expected: both return at once. Controls: a shrink that fits, and a `clear` of each map, with the same values
(20/20 on this tree, 20/20 on kovan 0.2.6).

### Suggested fix

Not tested. Keep the tables that did not fit until the guards and the latch are given back, and free them
then. For callers nothing changes; a failed shrink holds the memory of its copies a little longer.

### Supporting evidence

- Developer intent: `resize.rs:25-26` calls the wait for the guards "bounded: a guard holder runs its write to its
  end and waits for nothing".
- Prior reports: none. Pull request #28 is about the cost of a shrink that fails again and again. The line is from
  `4d62327`.

## Entry 6: A clear or a resize of the chained map runs destructors while it holds the latch

- **Finding ID**: D-6
- **Source**: code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hashmap/resize.rs:95-96`; the same order in `try_resize`, `resize.rs:75-76`

### Impact

A destructor of a value that clears the map it was in waits for the latch its own thread holds. The call
never returns, every later `clear` waits too, and the map never resizes again. Reads and writes go on.

### Trigger scenario

1. A thread clears the chained map (or its write resizes it).
2. The guard of that call is the last one that covers a batch of retired values, so its drop frees them.
3. The destructor of one of them calls `clear` on the same map.

How typical: it takes a value whose destructor clears its own map. A destructor that only inserts or
removes is not affected here: neither waits for the latch unless it meets a frozen link, and the links of
the published table are not frozen.

### Root cause

```rust
drop(guard);
self.resizing.store(false, Ordering::Release);
```

A guard drop runs destructors: kovan documents that they run "from inside any kovan call that reclaims:
`retire`, `pin`, `flush`, a guard drop, thread exit". The new table is published before these two lines, so
the latch protects nothing during the drop.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug6_chained_clear_from_a_destructor.rs`, no source modification:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug6_chained_clear_from_a_destructor
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed:

```
after 5s: the clears returned: false; another clear returns: false
```

Expected: both return. Control, in the same test: without the destructor's `clear` the same calls return.

### Suggested fix

Not tested. Release the latch first, then drop the guard, in both functions. For callers nothing changes.

### Supporting evidence

- Developer intent: no comment explains the order. The latch is documented as held "until after it publishes the
  new table" (`kovan-map/src/hashmap.rs:112-113`).
- Prior reports: none. Pull request #10 ("reentrant clears") changed only `kovan/src/guard.rs`. The lines came with
  pull request #24 (`0f88841`, release 0.1.21).
- Related, not a defect by the documentation: a `V::clone` that writes to the map while a resize clones the
  entries waits for that resize, which is its own thread.

## Entry 7: A pin() that panics in a clear or a resize leaves the latch taken for good

- **Finding ID**: D-7
- **Source**: code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hashmap/resize.rs:45-56`, `84-91`; `kovan-map/src/hopscotch/resize.rs:98-107`;
  `kovan-map/src/hopscotch.rs:481-489`

### Impact

After one caught panic the hopscotch map takes no write again, from any thread, and neither map can be
cleared. The chained map never resizes again. Thread IDs that become free later do not help.

### Trigger scenario

1. All 65,536 thread IDs are in use.
2. A thread that has none calls `clear`. The call takes the latch, then `pin()` panics ("kovan: exceeded
   maximum thread count (65536)").
3. The caller catches the panic. The latch stays taken.

A resize takes the latch before its `pin()` too. The write that asks for it has pinned before, so its thread has
an ID. Only in a thread-local destructor that runs after kovan's own exit, where each section claims an ID anew,
could that pin fail. This was read, not reproduced.

How typical: as entry 1 of the core's report (`autospec/kovan/confirmed-bugs.md`): 65,536 threads in kovan at
once, or as many guards that keep their ID for good. Pull request #54 keeps this panic of
`pin()` by decision, so the maps have to be correct after it.

### Root cause

Both maps take the latch and then pin. Each resize has an unwind guard (`Undo`) for a clone that panics, but it
is made after the pin, and `clear` has none.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug7_latch_kept_after_a_caught_id_panic.rs`, no source modification:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug7_latch_kept_after_a_caught_id_panic
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed, with IDs free again:

```
after 5s not done: ["a clear of the chained map", "an insert into the hopscotch map", "the growth of the chained map past 64 buckets at 10,000 entries"]
```

Expected: all three are done. Control, in the same test: with an ID free the same calls return.

### Suggested fix

Not tested. Pin first, then take the latch, in the four functions. A `clear` that finds the latch taken drops
its guard before it waits, so that it holds back no reclamation. For callers: the same panic, and the map works on
after it.

### Supporting evidence

- Developer intent: R13 of the ledger (pull request #41) repaired the same class for a clone that panics: the latch
  was released by a line that a panic skips.
- Prior reports: none. The audit's F-8 lists destructors of the maps that call `pin()`
  (`hashmap.rs:526`, `hashmap/table.rs:184`, `hopscotch.rs:557`, `hopscotch/table.rs:731`), which is another matter:
  what they should do without an ID is not decided yet. The code came with pull request #24 (`0f88841`).

## Entry 8: The 33rd key of one hash makes the hopscotch map double its table without end

- **Finding ID**: D-8
- **Source**: MC (`spec/hopscotch/MC_hunt_equal_hashes_live.cfg`); first seen in code review
- **Novelty**: PARTIALLY KNOWN
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hopscotch.rs:383-388`

### Impact

One `insert` never returns. It doubles the table until the allocation fails, which ends the process. Every
other write waits for each of these resizes.

### Trigger scenario

1. The hopscotch map holds 32 keys of one hash.
2. A 33rd key of that hash is inserted.

Fewer equal bits are enough for a large table: 33 keys that agree in the low 24 bits of their hash need more
than 2^24 buckets.

How typical: with the default hasher, by chance, never. It has a fixed seed (`foldhash::fast::FixedState`), so a
party that chooses the keys can compute keys of one hash in advance. With a weak hash of the caller's own, easily.

### Root cause

The entries of a home live in the 32 slots from it (`NEIGHBORHOOD_SIZE`, `hopscotch.rs:47`). An insert that finds
no slot, and nothing to displace, doubles the table and starts over:

```rust
InsertResult::NeedResize(back) => {
    pending = back;
    let current_capacity = table.capacity;
    drop(guard);
    self.try_resize(current_capacity * 2);
}
```

Keys of one hash share their home at every capacity, so the condition never changes.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug8_equal_hashes_grow_the_table_without_end.rs`, no source modification. The
test ends the insert once it sees 65,536 buckets or more, 1,024 times the table the 32 keys were in:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug8_equal_hashes_grow_the_table_without_end
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed:

```
33 keys of one hash: the table has 65536 buckets and the insert goes on
```

Expected: the insert returns. Controls: 32 keys of one hash in 64 buckets, and the chained map with 48 of them
(20/20 on this tree, 20/20 on kovan 0.2.6). In the model: `Termination` fails; the table doubles to the largest size
the model has.

### Suggested fix

This one needs a decision, because each way changes something for callers:

- A list of entries that did not fit, beside the table (or a chain at the home). Every lookup of a full home has to
  look there. No key is refused.
- A bound: once the table is much larger than its entries need, `insert` panics with a plain message. Callers get a
  panic instead of an endless allocation. This is the least code.
- State the limit in the documentation of the type and of `insert`, and leave the code.

### Supporting evidence

- Prior reports: pull request #24 names it under "Known limits": "HopscotchMap cannot hold more than 32 keys that
  share one full hash; the table keeps doubling. With a seeded hasher this needs a deliberate collision attack."
  The crate's documentation does not mention it, and the default hasher is not seeded at random. In the code since
  `26983de`.
- Counterexample: `spec/counterexamples/hopscotch-MC_hunt_equal_hashes_live.txt`.

## Entry 9: A resize asked for late replaces a table that has grown since by a smaller one

- **Finding ID**: D-9
- **Source**: MC (`spec/chained/MC_hunt_stale_resize.cfg`, `spec/hopscotch/MC_hunt_stale_resize.cfg`); first seen in
  code review
- **Novelty**: PARTIALLY KNOWN
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hashmap.rs:463-471` with `kovan-map/src/hashmap/resize.rs:57-59`;
  `kovan-map/src/hopscotch.rs:373-378` with `kovan-map/src/hopscotch/resize.rs:107-114`

### Impact

A grow makes the table smaller. The entries are all kept. The copy down and the copies back up are wasted work, and
until they are done the chained map has long chains and the hopscotch map is overfull. A shrink asked for late can
make a table smaller than its entries need in the same way.

### Trigger scenario

1. A write fills the table past its load factor. It computes the new capacity, twice the one it wrote to, and drops
   its guard.
2. The thread is held up there. The guard drop itself may do it: it runs destructors.
3. Other writes grow the table by several doublings.
4. The thread goes on and takes the latch. Its capacity is not the current one, so the table is replaced.

How typical: a thread that loses its processor between two instructions while others insert. It needs at least two
more doublings in that time, so it is rare, and most likely while a map fills up fast from many threads.

### Root cause

The new capacity is computed from the table of the write, and the only check under the latch is that it differs from the
current one (`hashmap/resize.rs:57-59`, `hopscotch/resize.rs:111`). Nothing ties the request to the table it was
computed from.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug9_late_grow_shrinks_the_table.rs`, no source modification. The delay is a
destructor that runs when the guard is dropped:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug9_late_grow_shrinks_the_table
```

| Method | Reproduced |
|---|---|
| Public API, each map | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed:

```
2000 entries: an insert replaced the 4096 buckets by 128
110 entries: an insert replaced the 256 buckets by 128
```

Expected: the capacity does not fall. Control: the same calls with the request made in time (20/20 on this tree,
20/20 on kovan 0.2.6). In the model: `ResizeDirection` fails after 45 states in each map.

### Suggested fix

Not tested in the code. Pass the capacity the request was computed from, and give the request up under the latch when it
is no longer the current one. A write that still finds the table too full asks again. For callers nothing changes.
Checked in the model: `MC_fix_stale_resize.cfg` of each map. The growth of a hopscotch insert that found no slot goes
through the same function; its loop starts over in any case.

### Supporting evidence

- Developer intent: "The map grows when its load factor exceeds 0.75 and shrinks when it falls below 0.25"
  (`hashmap.rs:181-182`).
- Prior reports: pull request #28 ("The threshold bounds the ask, not the copy") and `proofs/tla/hopscotch/README.md`
  record a shrink asked for late, as a state the search reaches while the properties hold. A grow that shrinks the
  table is not recorded.
- Counterexamples: `spec/counterexamples/chained-MC_hunt_stale_resize.txt`, `hopscotch-MC_hunt_stale_resize.txt`.

## Entry 10: An insert waits for the closure of a compute of another home

- **Finding ID**: D-10
- **Source**: MC (`spec/hopscotch/MC_hunt_reserved.cfg`, `MC_hunt_reserved_live.cfg`,
  `MC_hunt_reserved_wide_live.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hopscotch/displace.rs:153-157`

### Impact

An `insert` spins for as long as the closure of a `compute` runs, although the two keys have different homes. The
documentation names only the writers of the compute's own home and a resize.

### Trigger scenario

1. `compute` of an absent key reserves a free slot and calls its closure.
2. Another thread inserts a key whose own neighborhood is full. It finds a free slot further on and moves entries to
   bring that slot nearer.
3. The first slot from which it could move an entry is the reserved one. The insert takes it for a free slot, fails to
   claim it, and starts over.

How typical: it takes 32 taken slots in a row, which a table near three quarters full has in places, and a running
`compute` of a new key in the 31 slots before the next free one. The cost is the time of the closure.

### Root cause

```rust
let Some(entry) = word.entry() else {
    // Freed meanwhile, and nearer the home: nothing to move.
    return Ok(from);
};
```

A reserved slot holds no entry, so `move_toward` returns it as the slot that was freed. `link_in` then fails,
because the slot is not free, and `place` answers `Contended`. The next attempt meets the same slot.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug10_insert_waits_for_a_compute_of_another_home.rs`, no source modification:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug10_insert_waits_for_a_compute_of_another_home
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed:

```
after 5s the insert of a key of home 0 waits for the compute of a key of home 1
```

Expected: the insert moves another entry and returns. Controls: the same with an entry in that slot, and with the
compute at another place (20/20 on this tree, 20/20 on kovan 0.2.6). In the model: the wait is reached in 21 states
(`NoWaitForReserved`), and with a closure that never returns the insert never does (`WritersReturn`).

### Suggested fix

Not tested in the code. In `move_toward`, go on to the next slot when the word is reserved (and note that the step was
contended), and return the slot only when it is free. For callers nothing changes. The insert still waits when the
compute's home and its slot leave no entry to move. Checked in the model: `spec/hopscotch/MC_fix_reserved.cfg` for every
safety property, `MC_fix_reserved_wide_live.cfg` for the insert's return beside a closure that never returns, in a
layout where another entry can always move.

### Supporting evidence

- Developer intent: "A slow `f` stalls every writer of that home (and a resize) until it returns"
  (`kovan-map/src/hopscotch/conditional.rs:180-184`).
- Prior reports: none. The displacement is from pull request #24 (`0f88841`), the reservation from #25 (`37adc87`,
  release 0.1.22).
- Counterexamples: `spec/counterexamples/hopscotch-MC_hunt_reserved.txt`, `hopscotch-MC_hunt_reserved_wide_live.txt`.

## Entry 11: A lookup may miss a present key after a compute reused the slot the key moved out of

- **Finding ID**: D-11
- **Source**: code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hopscotch/displace.rs:112-118`, `kovan-map/src/hopscotch/conditional.rs:366-373`;
  relied on by `kovan-map/src/hopscotch/table.rs:594-604`

### Impact

`get` may answer `None` for a key that was in the map from before the call to after it. This is a defect by the
rules of the language only. x86-64, ARMv8, RISC-V and POWER forbid the outcome for the instructions these orders
compile to: the store that fills the slot is a release there that also orders the compute's own read before it, and
the lookup's two reads stay in order. That is by reasoning on their memory models, not by a run.

### Trigger scenario

1. A `compute` of an absent key finds a slot free.
2. Before it claims the slot, an entry comes to the slot and moves out of it again.
3. The compute claims the slot and fills it.
4. A lookup of the moved key, begun before the move, reads the slot and finds the compute's entry.
5. It reads its home's move stamp again, and by the rules of the language may read the old one. It takes its miss for
   final.

### Root cause

A miss is final when the move stamp has not changed. The comment at the check says why: "A scan that found the old
slot empty (or reused) acquired that store, so this re-read sees the advanced stamp". The chain needs the claim of a
reused slot to pass on what the store that emptied it released.

- An insert's claim is a compare-exchange that places the entry itself. It reads the emptying store and writes, so it
  continues that store's release sequence, and a reader of the entry acquires it too.
- A compute's claim places the reserved word, and the entry goes in with a plain store (`Reservation::fill`). A
  plain store continues nothing. The claim's order is `Release`, so the compute itself has not acquired the move
  either.

### Reproduction

`autospec/kovan-map/repro/gated/`: a private copy of the crate with one stop between the look and the claim of `place`
(`patch.py`), run by Miri, whose atomic loads return any value the language allows:

```
autospec/kovan-map/repro/gated/run.sh 100
```

| Seeds in which the key was not found | this tree | kovan 0.2.6 |
|---|---|---|
| The test | 5 of 100 | 7 of 100 |
| Control: an insert takes the slot | 0 of 100 | 0 of 100 |
| Control: flags that order the threads | 0 of 100 | 0 of 100 |
| The test, with the suggested fix | 0 of 100 | 0 of 100 |

Observed:

```
get answered None for a key that was in the map from before the call to after it
```

Expected: the key is found. Controls: an insert that takes the slot in place of the compute, and the same calls with
flags that order the threads. Through the public API of the unmodified crate Miri did not meet the interleaving in
64 seeds.

### Suggested fix

Not tested outside Miri. The success order of the claim in `link_in`: `AcqRel` in place of `Release`. On x86-64 the
instruction is the same. On ARMv8 `CASL` becomes `CASAL`. For callers nothing changes.

### Supporting evidence

- Developer intent: the comment quoted above, `table.rs:594-599`.
- Prior reports: none. The claim is from pull request #24 (`0f88841`), the reservation from #25 (`37adc87`).
- Not in the TLA+ model, which is sequentially consistent.

## Entry 12: A map asked for more than 2^63 buckets is made with 64

- **Finding ID**: D-12
- **Source**: code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hashmap/table.rs:103`, `kovan-map/src/hopscotch/table.rs:444`

### Impact

`with_capacity` promises "at least `capacity` buckets" and returns 64. The map works and grows as it fills. Every other
capacity that cannot be allocated fails, 2^63 with a panic.

### Trigger scenario

A capacity above 2^63 on a 64-bit target (above 2^31 on a 32-bit one), in a build without overflow checks. In practice
that is a capacity computed wrongly, such as a subtraction that went below zero.

### Root cause

`capacity.next_power_of_two().max(MIN_CAPACITY)`: without overflow checks `next_power_of_two` wraps to 0, and the least
capacity takes its place.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug12_capacity_that_wraps_to_nothing.rs`, no source modification:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug12_capacity_that_wraps_to_nothing
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Observed:

```
asked for 9223372036854775809 buckets, got (chained, hopscotch) [Some(64), Some(64)]
```

Expected: a panic, as for 2^63. Controls: 2^63 is refused, and 1,000 gives 1,024 (20/20 on this tree, 20/20 on kovan
0.2.6).

### Suggested fix

Not tested. `checked_next_power_of_two` with a plain panic message, in the two places. For callers: a panic in a
release build too, as in a debug build today.

### Supporting evidence

- Prior reports: none. In the code since `26983de`.

## Entry 13: During a clear of the hopscotch map a walk yields a key that get no longer finds

- **Finding ID**: D-13. The proof-coverage audit lists the same defect as F-4.
- **Source**: MC (`spec/hopscotch/MC_hunt_clear_walk.cfg`); first seen in code review
- **Novelty**: NEW
- **Status**: REPRODUCED
- **Location**: `kovan-map/src/hopscotch.rs:498-519`

### Impact

While a `clear` runs, `get` answers that a key is absent and a walk that starts after it yields the key. The
documentation of `iter` promises the opposite: "an entry the walk finds in a slot is one a lookup finds too". No
state is left wrong: the `clear` empties the map.

### Trigger scenario

1. A `clear` has emptied slot i and taken away the hop bits of home i.
2. An entry of home i sits in one of the slots i+1 to i+31, which the `clear` has not reached.
3. A `get` of its key finds no hop bit and answers `None`.
4. A walk starts, reaches that slot before the `clear` does, and yields the entry.

How typical: any `clear` with readers beside it. The window is up to 31 slots of the clear's loop.

### Root cause

One pass of the loop empties slot i and then clears the hop bits of home i (`hopscotch.rs:498-519`). The entries of
home i can sit up to slot i+31.

### Reproduction

`autospec/kovan-map/repro/tests/test_bug13_walk_finds_what_a_lookup_no_longer_does.rs`, no source modification. It
is a stress test: one thread clears, one looks the key up and then walks:

```
cd autospec/kovan-map/repro && cargo test --release --no-fail-fast --test test_bug13_walk_finds_what_a_lookup_no_longer_does
```

| Method | Reproduced |
|---|---|
| Public API | 20/20 on this tree, 20/20 on kovan 0.2.6 |

Clears until the walk yielded the key: 82,578 clears in the 20 runs on this tree (at least 7, at most 13,228, one
hit in about 4,129), and 134,396 clears in the 20 runs on kovan 0.2.6 (at least 3, at most 56,354, one hit in about
6,720).

Observed:

```
get answered None, and a walk started after it yielded the key, with no insert between
```

Control: the chained map, whose `clear` publishes an empty table: none in a run of up to 200,000 clears or
120 s (20/20 on this tree, 20/20 on kovan 0.2.6).
In the model: `WalkValues` fails after 18 states.

### Suggested fix

Not tested in the code. Three ways, with what each changes for callers:

- **Clear the hop bits of home i-31 after slot i is emptied (recommended)**: the same loop and the same number of
  writes. A `get` during a `clear` finds a key until its slot is emptied, and the promise of `iter` holds. Checked
  in the model: `spec/hopscotch/MC_fix_clear.cfg` and `MC_fix_clear_wide.cfg`.
- Weaken the documentation of `iter`: "except while a `clear` runs". No code changes; callers lose the promise.
- Publish an empty table, as the chained map does: a `clear` becomes one atomic step, which is stronger than either, and
  allocates and retires a table.

### Supporting evidence

- Developer intent: the documentation of `iter` quoted above (`kovan-map/src/hopscotch/iter.rs:32-34`).
- Prior reports: none in the repository. The code came with pull request #24 (`0f88841`, release 0.1.21).
- Counterexample: `spec/counterexamples/hopscotch-MC_hunt_clear_walk.txt`.
