# Specular check of kovan-map in pull request #54

Revision checked: `db65b61` (kovan 0.2.7, the base of pull request #54), and kovan 0.2.6 (`7355dc8`) for every
defect. `kovan-map/src` is byte for byte the same in both. Tool: Specular 1.7.1 (checkout `9544db0b`), TLC
2026.11.26 (rev 1138302). Crate: `kovan-map`, the chained `HashMap` and the `HopscotchMap`. Done on
2026-12-23 and 2026-12-24.

## State in pull request #54

| Entry | State | Where |
|---|---|---|
| D-1, D-2 | fixed: `get_or_insert` of the chained map clones before it links | `kovan-map/tests/get_or_insert_test.rs` |
| D-3 | fixed: the chained map is invariant in `K` and `V` | doctest `hashmap::Invariant` in `kovan-map/src/hashmap.rs` |
| D-4 | fixed: an insert keeps its key and value in its own frame, so those a claim that lost did not use are dropped after the home guard, and so are those of a write whose scan under the guard unwinds (a case this check did not list); a replaced entry is retired after the guard too | `kovan-map/tests/drops_after_the_guard.rs` |
| D-5 | fixed: a resize keeps the tables whose copy did not fit until it gave the guards and the latch back, and clones an entry only once a slot for it is found; the tables of a resize that unwinds are freed after the latch. `clear`'s retires stay under the guards: kovan frees what a pinned thread retired at that thread's guard's drop, which is after them (the finding's control shows the same) | `kovan-map/tests/drops_after_the_guard.rs` |
| D-6 | fixed: a resize and a clear of the chained map let the latch go, then retire the old table and drop their guard; the table of a migration that unwinds is freed after the latch. Left open, in both maps: a resize and a clear pin with the latch taken, and a pin that meets sixteen epoch changes in a row frees what its walks released before it returns, so a destructor run there that clears the same map waits for the latch for good. Not reproduced | `kovan-map/tests/chained_frees_after_the_latch.rs`, `kovan-map/tests/drops_after_the_guard.rs` |
| D-7 | fixed: the latch is released when the pin of a clear or a resize panics | `kovan-map/tests/no_id.rs` |
| D-8 | documented, by decision: the limit of 32 keys of one hash is stated on `HopscotchMap` | `kovan-map/src/hopscotch.rs`, "Keys of one hash" |
| D-9 | fixed: a resize request carries the capacity it was worked out from and is given up under the latch when the table no longer has it, in both maps | `kovan-map/tests/late_resize.rs`; `proofs/tla/hopscotch` (`HS_late_grow`, `HS_mut_late_resize`), `proofs/tla/chained` (`CM_late_grow`, `CM_mut_late_resize`) |
| D-10 | fixed: a displacement step passes a slot a compute reserved and moves an entry further on. The insert still waits when no other entry can move, which `compute`'s documentation says | unit test `an_insert_moves_an_entry_past_a_slot_a_compute_of_another_home_reserved`; `proofs/tla/hopscotch` (`HS_live_beside_compute`, `HS_mut_move_takes_reserved`) |
| D-11 | fixed: the claim of a slot acquires as well as releases | `repro/gated/run.sh`, which now puts the old order back to show the miss: under Miri the key was missed in 0 of 100 seeds with the fix (both controls 0 of 100), and in 7 of 100 with the old order |
| D-12 | fixed: a capacity no power of two holds panics | `kovan-map/tests/capacity.rs` |
| D-13 | fixed: a clear keeps a home's hop bits until the last slot of its neighborhood is emptied | `kovan-map/tests/clear_walk.rs` |

The model in `spec/` is of the revision checked. Its configurations named `MC_fix_*` describe
the code as it is now for D-1, D-2, D-9, D-10 and D-13.

The reproductions under `repro/` and the scripts beside them are the record of the confirmation
at the revision checked. At the head of this pull request an entry marked fixed no longer
reproduces: the test named in its row holds the code to the fix. Where a script builds kovan
without `std` through `default-features = false`, that was the way at the revision checked; the
std-free build is now the `no-std` feature (`default-features = false, features = ["no-std"]`).

## Result

**Thirteen defects, all present in 0.2.6, all reproduced on real code**: twelve through the public API of the
unmodified crate, one (a memory order) under Miri with one stop added to a private copy. They are in
`confirmed-bugs.md`; none is fixed at the revision checked. Two let safe code read a value that was freed (D-1,
D-3), five can hang a thread and others with it (D-4 to D-7 and, for the time of a closure, D-10), one doubles a
table until memory ends (D-8). Two were also found by this pull request's proof-coverage audit, by reading: D-2 is
its F-7 and D-13 its F-4.

**On the paths that were modeled, nothing else was found**: a resize, a clear and a displacement beside writes,
reads and walks; the conditional operations; what a guard protects; a clone that panics in a resize. Every
search that was to pass ended with no error, and every recorded run of the real code is a behaviour of the
models. "Limits" says how far that goes.

## What was checked

1. **Two models, one for each map**, written from the code and not from the repository's own models, with one
   action for each atomic step of the code (`spec/chained/`, `spec/hopscotch/`): the walk that unlinks deleted
   nodes, the marks, the held links of a conditional write, the freeze, copy and publish of a resize, its undo; the
   home guards, the control words with their move stamps, the claim of a slot, the displacement, the copy of a
   table under every guard, a clear slot by slot; lookups and walks. kovan is in them by its documented contract:
   a guard protects what was reachable at a load through it, and a retired node that no guard protects may be
   handed out again at once.
2. **Exhaustive search** within the bounds named under "Limits" (`spec/RESULTS.txt`): 41
   configurations searched to the end, no violation.

   | Map | Configuration | What | Distinct states | Time |
   |---|---|---|---|---|
   | chained | `MC` | every write beside every other and beside a read or a walk, one chain of two keys; three threads, one call each | 929,133 | 64 s |
   | chained | `MC_third_inserts` | the same with an insert as the third call | 4,626,815 | 212 s |
   | chained | `MC_third_removes` | the same with a remove as the third call | 2,309,117 | 129 s |
   | chained | `MC_hunt_resize` | a grow from one bucket to two beside a write of any kind and a `get` | 306,728 | 22 s |
   | chained | `MC_hunt_shrink` | a shrink from two buckets to one beside two writes and a `get` | 5,751,291 | 374 s |
   | chained | `MC_hunt_clear` | a clear beside two writes and a `get` or a walk | 824,452 | 63 s |
   | chained | `MC_hunt_clone_undo` | a clone that may panic at each copy of a resize, beside a write and a `get` | 233,289 | 30 s |
   | chained | `MC_hunt_clone_undo_two` | the same in a table of two buckets with an entry in each | 130,218 | 22 s |
   | chained | `MC_hunt_conditional` | conditional writes of one key that is there; three threads, one call each | 842,204 | 69 s |
   | chained | `MC_hunt_conditional_row` | the same, one call beside three in a row | 148,873 | 14 s |
   | chained | `MC_hunt_conditional_absent` | conditional writes of a key that is absent at the start; three threads, one of them with two calls | 2,296,667 | 224 s |
   | chained | `MC_hunt_guard` | nodes unlinked, retired and handed out again at once, beside another write and a read or a walk | 4,757,846 | 371 s |
   | chained | `MC_hunt_iter` | a walk of the map beside writes and a resize | 249,911 | 29 s |
   | chained | `MC_hunt_own_node_still` | the control of D-1: no retire moves the epoch | 391 | 2 s |
   | chained | `MC_hunt_resize_live` | every call returns: a grow beside a write of any kind | 8,186 | 6 s |
   | chained | `MC_hunt_conditional_live` | every call returns: two conditional writes in one chain | 8,161 | 7 s |
   | chained | `MC_hunt_conditional_resize_live` | every call returns: two conditional writes of one key while a third thread makes the table grow and shrink | 496,168 | 378 s |
   | chained | `MC_hunt_undo_live` | every call returns: a clone of the resize panics | 11,630 | 10 s |
   | chained | `MC_fix_own_node` | the suggested fix of D-1 and D-2, with epochs that move and clones that panic | 6,710 | 7 s |
   | chained | `MC_fix_stale_resize` | the suggested fix of D-9 | 1,455,278 | 119 s |
   | hopscotch | `MC` | every write beside every other and beside a read, a walk, an insert or a remove, two keys of one home; three threads, one call each | 766,433 | 77 s |
   | hopscotch | `MC_hunt_resize` | a grow from two homes to four beside two writes and a `get` | 1,638,282 | 155 s |
   | hopscotch | `MC_hunt_shrink` | a shrink from four homes to two beside two writes and a `get` | 1,243,528 | 111 s |
   | hopscotch | `MC_hunt_shrink_fails` | a shrink whose copy does not fit | 1,222,347 | 117 s |
   | hopscotch | `MC_hunt_clear` | a clear beside two writes and a `get` or a walk | 601,091 | 41 s |
   | hopscotch | `MC_hunt_clone_panic` | a clone that may panic in a resize's copy and in `get_or_insert` | 2,846,609 | 214 s |
   | hopscotch | `MC_hunt_conditional` | conditional writes of one key; three threads, one of them with two calls | 1,651,560 | 120 s |
   | hopscotch | `MC_hunt_conditional_absent` | the same on a key that is absent at the start | 830,759 | 63 s |
   | hopscotch | `MC_hunt_displace` | an insert that has to move an entry, beside two writes and a read or a walk of the keys it moves or adds | 1,327,514 | 118 s |
   | hopscotch | `MC_hunt_displace_wide` | the same in a neighborhood of three slots, with fewer kinds of calls | 770,738 | 66 s |
   | hopscotch | `MC_hunt_displace_two` | two writes that move entries of each other's homes, beside two reads | 255,075 | 26 s |
   | hopscotch | `MC_hunt_guard` | entries retired and handed out again at once, any retire may move the epoch, beside another write and a read or a walk | 798,470 | 78 s |
   | hopscotch | `MC_hunt_iter` | a walk of the map beside a displacement and two writes | 589,812 | 47 s |
   | hopscotch | `MC_hunt_resize_live` | every call returns: a grow beside a write of any kind | 8,195 | 7 s |
   | hopscotch | `MC_hunt_conditional_resize_live` | every call returns: two conditional writes of one key while a third thread makes the table grow and shrink | 86,717 | 47 s |
   | hopscotch | `MC_hunt_displace_live` | every call returns: two displacing inserts | 6,489 | 6 s |
   | hopscotch | `MC_fix_clear` | the suggested fix of D-13 | 617,155 | 46 s |
   | hopscotch | `MC_fix_clear_wide` | the same in a neighborhood of three slots | 91,263 | 10 s |
   | hopscotch | `MC_fix_reserved` | the suggested fix of D-10, safety | 889,826 | 84 s |
   | hopscotch | `MC_fix_reserved_wide_live` | the suggested fix of D-10: the insert returns though the closure never does | 768 | 3 s |
   | hopscotch | `MC_fix_stale_resize` | the suggested fix of D-9 | 7,012 | 5 s |

   Checked in every state of the safety searches: every answer is one the key's value allows at a moment of the call
   (`Linearizable`), the table holds exactly the entries it should (`AbsIsContent`), no thread touches a node its
   guard does not protect (`NoUnprotectedRead`), nothing reachable is retired and nothing retired twice, no write
   lands in a table after it was copied (`OldFrozen`, `FrozenFinal`; `OldHeld`), one holder for each held link and
   home guard, exact hop bits, an exact count when no write is pending, every entry walked exactly once, and no
   latch, guard, frozen or held link left at rest. `spec/brief-coverage.md` lists which is on where.

   Of the branches of the models' steps these searches take 119 of 124 in the chained model and 148 of 152 in the
   hopscotch model. The other 9 are what the model does when it has no node or table left, which no search met
   (`NodesSuffice`). The list is `spec/branch-coverage.txt`.
3. **Known defects found by the search**, each with its counterexample in `spec/counterexamples/`:

   | | Map | Configuration | Violated | Distinct states | Steps |
   |---|---|---|---|---|---|
   | D-1 | chained | `MC_hunt_own_node` | `NoUnprotectedRead` | 499 | 29 |
   | D-2 | chained | `MC_hunt_clone_panic` | `CountExact` | 45 | 7 |
   | D-8 | hopscotch | `MC_hunt_equal_hashes_live` | `Termination` | 61 | 61 |
   | D-9 | chained | `MC_hunt_stale_resize` | `ResizeDirection` | 659,823 | 45 |
   | D-9 | hopscotch | `MC_hunt_stale_resize` | `ResizeDirection` | 2,593 | 45 |
   | D-10 | hopscotch | `MC_hunt_reserved` | `NoWaitForReserved` | 426 | 21 |
   | D-10 | hopscotch | `MC_hunt_reserved_live` | `WritersReturn` | 648 | 35 |
   | D-10 | hopscotch | `MC_hunt_reserved_wide_live` | `WritersReturn` | 737 | 48 |
   | D-13 | hopscotch | `MC_hunt_clear_walk` | `WalkValues` | 581 | 18 |

4. **Random walks** past those bounds, no violation: chained `MC_sim` 4,432,106 states in 5,161 walks, chained
   `MC_sim_chain` 2,635,714 states in 3,039 walks, hopscotch `MC_sim` 3,664,994 states in 3,265 walks, hopscotch
   `MC_sim_displace` 1,680,227 states in 1,471 walks.
5. **Checks of the checks.** 35 configurations with a defect planted in the model (for `NodesSuffice` a bound
   set too low, for `TypeOK` of the chained model a constant set wrong), each caught by the invariant it should violate
   (`MC_seeded_*`: chained 18, hopscotch 17; some plant one defect for two or
   three invariants). Every invariant fails in at least one configuration.
6. **Recorded runs of the real code** (`traces/`, `harness/`). A private copy of the crate is instrumented at the
   same steps. 21 traces of the chained map (17,285 events) and 31 of the hopscotch map (29,554 events), two of each
   scenario and one of each that fixes an order. Every trace is a behaviour of its model; all 87 actions of the
   models that stand for code were driven (`harness/trace-coverage.md`).
7. **Negative controls of the trace check** (`traces/RESULTS.txt`): 102 tampered copies of traces (46 of the chained
   map's, 56 of the hopscotch map's) and 24 runs of the instrumented copy with a planted defect (12 defects, two
   runs of each). All are refused.

## The defects

All are in `confirmed-bugs.md` with trigger, root cause, reproduction and a suggested fix. None of the fixes was
tried in the crate itself: those marked "model" were checked in the model, the one marked "under Miri" in a private
copy.

| | What | Where | Needs | Fix |
|---|---|---|---|---|
| D-1 | chained: a value can be freed while `get_or_insert` clones it for the caller | `hashmap.rs:386-398` | a deleted node at the end of the chain, an epoch advance in the call's own retire, a removal of the new key within the clone | model |
| D-2 | chained: after a clone that panicked in `get_or_insert`, `len` and `is_empty` leave out the entry | `hashmap.rs:395-399` | a panicking clone, caught | model |
| D-3 | chained: the map is covariant in K and V, so safe code reads a value back as another type | `hashmap.rs:110-121` | a key or value type with a lifetime in it | |
| D-4 | hopscotch: a claim that lost drops its key and value under the home guard | `hopscotch/displace.rs:45-47` | a destructor that writes to the map, and two claims of one key | |
| D-5 | hopscotch: a shrink that does not fit drops its copies under every guard | `hopscotch/resize.rs:149` | a destructor that writes to the map, 32 full slots in a row | |
| D-6 | chained: a clear and a resize drop their guard, and with it run destructors, before they release the latch | `hashmap/resize.rs:75-76`, `95-96` | a destructor that clears the map | |
| D-7 | both: a `pin()` that panics for want of a thread ID leaves the latch taken for good | `hashmap/resize.rs:45-56`, `84-91`; `hopscotch/resize.rs:98-107`; `hopscotch.rs:481-489` | 65,536 thread IDs in use, the panic caught | |
| D-8 | hopscotch: the 33rd key of one hash doubles the table until memory ends | `hopscotch.rs:383-388` | 33 keys of one hash | a decision |
| D-9 | both: a resize asked for late replaces a table that has grown since by a smaller one | `hashmap/resize.rs:57-59`; `hopscotch/resize.rs:107-114` | a writer held up while others double the table twice | model |
| D-10 | hopscotch: an insert waits for the closure of a `compute` of another home | `hopscotch/displace.rs:153-157` | 32 taken slots in a row, a running `compute` in them | model |
| D-11 | hopscotch: a `get` may miss a key that is there, by the rules of the language | `hopscotch/displace.rs:112-118` | a slot emptied by a move, then filled by a `compute`, during the lookup; x86-64, ARMv8, RISC-V and POWER forbid it | under Miri |
| D-12 | both: a capacity above 2^63 gives a map of 64 buckets | `hashmap/table.rs:103`; `hopscotch/table.rs:444` | a capacity computed wrongly | |
| D-13 | hopscotch: during a `clear` a walk yields a key that `get` no longer finds | `hopscotch.rs:498-519` | a lookup and then a walk beside a clear | model |

Reproduced: each of the 14 tests that show D-1 to D-10, D-12 and D-13 failed in 20 of 20 runs on this tree and in 20
of 20 on 0.2.6, and each of the 15 controls passed in all of them. D-11 under Miri: the key was missed in 5 of 100
seeds here and in 7 of 100 on 0.2.6, and in none of the 600 seeds of its controls and of the copy with the suggested
fix. `repro/results/tally.txt` has every count. Severity and likelihood: `.bug-severity.md`.

## Where the crate relies on what the core's findings break

`autospec/kovan/confirmed-bugs.md` lists six findings in `kovan` itself. Every call of the maps takes a guard and
relies on it, so the maps have the core's D-1, D-2 and D-3 too: after a caught thread-ID panic, or in a destructor of
a thread-local that runs after kovan's own exit, what a map call loads may be freed under it. That is not counted here
as a defect of the maps. D-7 is one: the latch is the maps' own.

## Observations that are not defects

- No write of either map has a bound on its retries. Beside a bounded number of other calls every call returns
  (the `*_live` configurations above). Beside a thread that never stops inserting and removing another key, with
  the table growing and shrinking, a conditional write can lose every race and never return
  (`MC_hunt_endless_live`, both maps; the loops are in `spec/counterexamples/`): in the chained map a resizer loses
  its freeze of one link each time, in the hopscotch map a writer finds the latch taken each time. No thread waits
  for one that has stopped there. The documentation promises no bound.
- The hopscotch map's `clear` is not one step: a reader beside it can find some keys gone and others still there. The
  documentation does not promise more.
- An insert of a key that is present stores the new key object, where the standard library's map keeps the old one.
- The documentation of the chained map's `compute` does not name every writer that waits for its closure: a write that
  has to pass the held link waits too.
- A `V::clone` that writes to the chained map while a resize runs it waits for that resize, which is its own thread.
- Nine destructors of kovan's structures call `pin()` (the audit's F-8), four of them in this crate
  (`hashmap.rs:526`, `hashmap/table.rs:184`, `hopscotch.rs:557`, `hopscotch/table.rs:731`). What they should do on a
  thread that can get no ID is not decided yet. These four have their table to themselves and take the guard only
  because `Atomic::load` asks for one. `kovan` has a load without one for exclusive access, for its own use
  (`Atomic::load_raw`, `kovan/src/atomic.rs:77`); with a public one like it they would need no ID (not tested).

## Limits

- **Bounds.** The searches hold for the sizes searched: two or three threads, one to three calls each, up to three
  keys in the chained map and six in the hopscotch map, tables of one to four buckets or two to eight homes,
  neighborhoods of 2 or 3 slots, at most five tables in one run (a resize that finds no table left is not done). The
  code has 64 buckets at least and neighborhoods of 32 slots. The traces use the code's sizes.
- **Sampled, not searched to the end.** Four and five threads with four calls each, resizes up and down, and
  displacement in larger tables: random walks only (above). Walks can find a violation; they do not show there is none.
- **Sequential consistency.** The models have one order of all steps. Memory orders are not checked by them. D-11 came
  from reading the orders of one path; the other orders were read, and are checked by the repository's own Miri and loom
  runs, not by this check.
- **Not modeled**: kovan's own algorithm (its contract is used); hashing, tag bits and prefetches; destructors that
  call back into a map, variance and `pin()` that panics (D-3 to D-7 rest on reproductions); a wrap of the move
  stamp after 2^31 moves; `len`, `capacity`, `keys`, `values`, `extend`, `force_remove`, the drop of a map and
  `into_iter`, which were read only. `compare_and_swap` and `compare_and_remove` are `replace_if` and `remove_if`
  with an equality test and were not driven on their own.
- **Folded steps.** The hopscotch model takes three stretches of code as one step each: the scan under a home guard,
  the copy of a table under all of them, and a clear's work on one slot. `GuardExclusive` checks what makes that
  sound: while a home is held, only its holder changes its word and its entries.
- **The traces** show that the recorded runs are behaviours of the models, nothing about interleavings that did not
  occur. kovan has no hooks, so whether a retire moved the epoch (D-1) is not visible in them, and the clock is a full
  fence, so they cannot show a weak order.
- **Fixes.** None was made in the crate. A fix that the model accepts is still untested code.
- **Prior reports**: issues, titles and bodies of pull requests, the regression ledger, the change log, commit subjects;
  not review threads.

## How it was run

- By hand, following Specular's phases (code analysis, specification, harness, validation, confirmation,
  classification), not through its agent pipeline.
- Everything is under `autospec/kovan-map/`. The crate is not changed: the hooks and the stop for D-11 go into private
  copies.
- TLC and the Rust runs were done on a second machine (16 threads, shared with other jobs, 4 workers), so the seconds
  above are rough.
- `spec/RESULTS.txt` is one batch with the final files, but for `MC`, `MC_third_inserts` and `MC_third_removes` of
  the chained map: they were one search, which met its time limit in that batch because the machine was busy, and
  ran after it.
- `traces/RESULTS.txt` is from the day the traces were recorded. Only comments of the modules changed after it; all 52
  traces were validated once more against the final files, each with the same result.
- `persistent-findings-context.json` and `spec/persistent-findings/` are written by the `specular findings` tool (the
  findings with copies of their evidence, for a later Specular run to look up). The first holds the path of the checkout
  and is ignored by git.

## Run it again

```
export TLA2TOOLS=<Specular>/lib/tla2tools.jar COMMUNITY=<Specular>/lib/CommunityModules-deps.jar
cd autospec/kovan-map/spec
./check.sh 4                                             # all 93 configurations: 81 minutes here
./coverage.sh 4                                          # the branches of the models that the searches take
../harness/run.sh 2                                      # record two traces a scenario
./validate.sh chained ../traces/chained/*.json           # each PASS
./validate.sh hopscotch ../traces/hopscotch/*.json
./controls.sh chained; ./controls.sh hopscotch           # each line refused
cd ../repro && ./run.sh 20                               # the failing tests are the reproductions
gated/run.sh 100                                         # D-11 and its controls, under Miri
```

Java 21 or docker is needed for TLC (`run.sh` uses the image `eclipse-temurin:21-jre` when there is no Java), a nightly
toolchain with Miri for the last line.

## Files

| Path | What |
|---|---|
| `modeling-brief.md`, `analysis-report.md`, `defect-ledger.json` | the code analysis |
| `spec/chained/`, `spec/hopscotch/` | the two models: `*_state`, `*_write`, `*_read`, `*_table` and, for the hopscotch map, `hop_move` (the steps); `base` (invariants), `MC` (bounds), `Trace` (trace validation); the configurations |
| `spec/check.sh`, `spec/RESULTS.txt`, `spec/counterexamples/` | the batch, its results, the counterexamples one line a step |
| `spec/coverage.sh`, `spec/branch-coverage.txt` | the branches of the models' steps that the complete searches take |
| `spec/brief-coverage.md`, `spec/instrumentation-spec.md` | what each configuration covers; each trace event, its line of code and what is checked |
| `harness/` | the instrumentation script and its hooks, the recorder, the scenarios, `trace-coverage.md` |
| `traces/` | the recorded runs, the runs of planted defects (`defects/`), `RESULTS.txt` |
| `repro/` | the reproductions and controls through the public API, D-11 (`gated/`), `results/tally.txt` |
| `confirmed-bugs.md`, `confirmation/D-*/` | the defects in full; a note and a machine-readable record for each |
| `.bug-severity.md`, `.summary-findings.md` | severity and likelihood; the findings in one line each |
