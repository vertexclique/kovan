# Specular check of kovan

The core crate, `kovan`. Tool: Specular 1.7.1 (checkout `9544db0b`), TLC 2026.11.26 (rev
1138302). Everything here describes the code of `20b660f` (pull request #54); the last check
was made on 2026-12-24.

| Checked | Why | Outcome |
|---|---|---|
| `8eba37a`, pull request #53 | the first use, which that pull request changes | no defect in the lines it changes; six in code it does not change (D-1 to D-6), all in 0.2.6 (`7355dc8`) too |
| the fixes of those six, while they were made (pull request #54) | the fixes, and the state they add: a thread with no ID that retires, flushes and exits | one defect the first form of the fixes made (D-7, never released), and two of the exit that are in 0.2.6 too (D-8, D-9) |
| `20b660f`, pull request #54 | the code as it is, with the fixes of all nine | no violation, no reproduction fails |

## Result

**The code as it is: no violation found, one state aside that the code documents** (below).
20 configurations of the model were searched to the end, six of them a second time with every
interleaving, and three were sampled by random walks. 33 recorded runs of the real code are
behaviours of the model. The reproductions of all nine defects pass.

**Nine defects found, all fixed.** Each one's old behaviour is kept as a switch in the model,
and the search still finds it there.

**What the code leaves, and says so:**

- A guard that is never dropped past its thread's exit (`mem::forget`) keeps its thread ID and
  its reservation for the rest of the process, and the last partial batch of its thread, fewer
  than 64 values retired after the exit, is never submitted: no step of that thread is left
  that could do it. (`kovan::Guard`, "A guard that outlives the thread's exit"; `CHANGELOG.md`,
  0.2.7.)
- Once all 65,536 IDs were handed out, a claim can still find none with one free: when, within
  its last pass, an ID is released behind it and other threads take every ID ahead of it (the
  comment at `claim_reused`, `slot.rs`). `MC_hunt_id_words` shows that state with three threads
  and two IDs; with an ID for each of three threads no claim fails (`MC_hunt_id_apart`).

## The defects

In full in `confirmed-bugs.md`, with trigger, cause, reproduction, fix and regression tests.

| | What the code did | Fixed in | Holds in | Found before the fix by |
|---|---|---|---|---|
| D-1 | After a `pin()` that panicked for lack of a thread ID and was caught, the thread's later guards protected nothing | `1d063ea` | `MC_hunt_guard_exhaustion`, `_free` | `MC_seeded_pin_count_kept`, `_free` |
| D-2 | A guard kept in a thread-local past its thread's exit no longer protected what it loaded | `1d063ea` | `MC_hunt_guard_exit`, `MC_hunt_guard_exit_retire` | `MC_seeded_exit_ends_section`, `_free` |
| D-3 | Dropping a guard from before the exit ended a section started after it, under its live guard | `1d063ea` | `MC_hunt_guard_exit_late`, `MC_hunt_guard_exit` | `MC_seeded_exit_ends_section_late`, `_late_free` |
| D-4 | A `retire()` or `flush()` with no ID left panicked, and after a caught panic of a flush the later ones did nothing | `1d063ea` | `MC_noid`, `MC_noid_late` | `MC_seeded_retire_claim_panics`, `MC_seeded_flush_claim_panics` |
| D-5 | A thread that retired while no ID was to be had ended the process when it exited | `1d063ea` | `MC_hunt_exit_exhaustion`, `MC_noid`, `MC_noid_late` | `MC_seeded_exit_claim_panics` |
| D-6 | Once every ID had been handed out, a claim could panic with an ID free | `a4fc2de` | `MC_hunt_id_stale`, `MC_hunt_id_shared`, `MC_hunt_id_apart` | `MC_seeded_one_pass_claim` |
| D-7 | After an exit that got an ID while it placed a batch without one, what the thread retired was never freed (the first form of D-5's fix, never released) | `1d063ea` | `MC_hunt_exit_noid_late` | `MC_seeded_exit_stays_owed` |
| D-8 | A guard that a destructor of the exit kept left the thread's later guards without a reservation | `1d063ea` | `MC_hunt_exit_forgotten`, `_free` | `MC_seeded_exit_drops_kept`, `_id`, `_free` |
| D-9 | A destructor that dropped a late section's last guard inside a flush gave the thread's ID back under that flush | `1d063ea` | `MC_owed_exit`, `MC_owed_exit_beside` | `MC_seeded_exit_inside`, `_id` |

Reproduced through the public API, 20 runs of each test on each tree
(`repro/results/tally.txt`):

| | 0.2.6 | The code as it is |
|---|---|---|
| D-1 to D-5, D-8, D-9 | fail 20 of 20 | pass 20 of 20 |
| D-6, with one stop added to a private copy of the crate | fails 20 of 20 | passes 20 of 20 |
| D-7 (on the first form of the fix: fails 20 of 20) | not reached: the test and its control end in D-5's abort | passes 20 of 20 |
| The other controls | pass 20 of 20 | pass 20 of 20 |

Severity and likelihood: `.bug-severity.md`.

## What was checked

1. **A model of the code**, one action for each atomic step (`spec/`): the first use (the table,
   the pages, their three writes a group), the claim of a thread ID with and without one left,
   pin, load, drop, replace, retire, scan and insertion, traversal, free, flush, the epoch
   advance, the exit in its three forms (a guard live, no ID, a destructor that keeps a guard),
   and destructors that call kovan themselves.
2. **Exhaustive search** (`spec/RESULTS.txt`), no violation, search complete:

   | Configuration | What | Distinct states | Time |
   |---|---|---|---|
   | `MC` | two threads, every operation once, one retires and flushes; the first use included | 4,639,781 | 242 s |
   | `MC_hunt_firstuse` | three threads race the first use; 4 IDs, 2 pages of 2 groups | 769,139 | 65 s |
   | `MC_hunt_firstuse_scan` | a retiring thread's scan beside the build of the second page | 642,295 | 43 s |
   | `MC_hunt_exit` | two threads, exit and sections after it, with spare IDs | 354,747 | 27 s |
   | `MC_hunt_guard_exhaustion` | one ID for two threads that retire: a pin that finds none | 224,819 | 19 s |
   | `MC_hunt_guard_exhaustion_free` | the same, one of the two retires | 85,545 | 10 s |
   | `MC_hunt_exit_exhaustion` | one ID: a thread that retired without one exits | 53,909 | 10 s |
   | `MC_noid` | one ID: a thread with none retires what another's guard holds, flushes, exits | 211,368 | 19 s |
   | `MC_noid_late` | the same after its exit | 378,284 | 30 s |
   | `MC_hunt_id_stale` | two threads, two IDs, every ID handed out: a claim beside releases and claims | 3,426 | 5 s |
   | `MC_hunt_id_shared` | three threads, two IDs, in one word | 167,496 | 17 s |
   | `MC_hunt_id_apart` | an ID for each of three threads, a word each | 170,735 | 25 s |
   | `MC_hunt_guard_exit` | a guard kept past the exit, loads and pins there, beside a thread that retires | 3,254,207 | 193 s |
   | `MC_hunt_guard_exit_retire` | the same, the thread retires before and after the exit | 2,210,026 | 138 s |
   | `MC_hunt_guard_exit_late` | one thread, D-3's order | 235 | 5 s |
   | `MC_hunt_exit_noid_late` | an exit with no ID whose destructor gets one, and a retire after it | 207,901 | 17 s |
   | `MC_hunt_exit_forgotten` | a destructor the exit runs pins and keeps the guard | 7,163,583 | 461 s |
   | `MC_hunt_exit_forgotten_free` | the same, and the thread loads through that guard, swaps the value out, retires it and flushes | 9,039,856 | 537 s |
   | `MC_owed_exit` | a destructor inside a flush or a retire drops the last guard of a late section | 1,137,664 | 71 s |
   | `MC_owed_exit_beside` | the same inside a retire, beside a thread that claims an ID meanwhile | 6,960,775 | 480 s |

   The invariants, what each stands for and where it is checked: `spec/brief-coverage.md`.
   In short: one table and one page for each index, whole before they are published; an ID has
   one owner and a page before it is handed out; a live guard has an active slot; no value is
   freed while a guard that loaded it is live, or twice, or never; a flush empties its thread; a
   thread with no ID stamps births with an epoch that is neither ahead of the real one nor
   behind the one it has seen; an exit never panics, never runs inside a reclamation and never
   stays owed; only a pin panics, and only with every ID in use.
3. **Checks of the checks.** 29 configurations with a defect put into the model
   (`MC_seeded_*`): 16 with what the code did before a fix, 5 with what the new steps
   could have got wrong, 8 with a defect of a retire or of the first use. Each finds the
   violation of the invariant named for it.
4. **Recorded runs of the real code** (`traces/`, `harness/`). A private copy of the crate is
   instrumented at the same steps; ten scenarios, three runs each, among them a thread with no
   ID that retires, flushes and exits, and three runs picked out of 680 more for the three
   steps that need another thread inside a window of a few instructions. All 33 traces are
   behaviours of the model: 61,697 events of 1,247 threads, every one matched, and every
   step the harness can record is in one of them (`traces/RESULTS.txt`). On the real
   bytes: 64 tables built, no byte of them other than zero before publication; 74 pages
   built, 128 of 128 groups whole at the compare-exchange (38 lost the race and were
   freed); 9,472 groups written, each checked after each of its three writes. Each thread first
   fills and frees memory of a page's and the table's size, so the allocator hands the code
   memory that is not zero.
5. **Negative controls of the trace check**: 53 traces, all refused
   (`traces/RESULTS.txt`). 35 are copies of two passing traces with one observation changed,
   one event removed or repeated, or two swapped; 18 are runs of the code with one of nine
   defects put into it, two runs each, five of the nine being what the code did before a fix.

## Limits

- **Bounds.** The exhaustive results hold for the sizes searched: one to three threads, up to
  four IDs, pages of one or two groups, up to four retired values a thread. The traces use the
  real sizes (128 groups a page, 64 IDs a word, batches of 64); those of a thread with no ID
  run with one page, 128 IDs, and the tests of the crate with all 65,536.
- **Sampled, not searched to the end.** An ID handed from an exited thread to another beside a
  retire with three threads, every operation of three threads, and three threads with fewer IDs
  than threads: random walks only. No violation in 13,438 walks over 2,271,498 states
  (`MC_sim_handover`), 7,735 walks over 2,390,512 states (`MC_sim`) and
  9,381 walks over 2,447,206 states (`MC_sim_noid`). Walks can find a violation; they do not
  show there is none.
- **A smaller search.** The configurations take the steps that no other thread can see first,
  and overwrite what an ended operation read, which no step reads again
  (`spec/brief-coverage.md`, "How the search is made smaller"). Six were searched a second time
  with every interleaving, with the same outcome.
- **Sequential consistency.** The model has one order of all steps. Memory orderings
  (`Relaxed`, `Acquire`, the `SeqCst` fences) are not checked by it; the repository's Miri,
  loom and shuttle runs are the tools for that.
- **Not modeled**: the helping slow path and escalation (the harness refuses a run that enters
  them; none did), the `recycle` feature, a destructor that panics, and a destructor that calls
  kovan inside the handle that a retire after the exit makes for itself. What D-9 could do
  through the slow path is therefore not known: no visible effect of it was produced.
- **Recorded runs show what they show**: that those runs are behaviours of the model, not that
  every run is. The interleavings they did not have are what the search is for.
- **kovan without `std`**, which pull request #54 adds after `20b660f`: not covered. There the
  program keeps a thread's state and calls the thread's exit itself, at any point of its life.
- **Other crates** (map, channel, queue, stm, mvcc): not covered here.
- `TableZeroUntilPublished` cannot fail by construction in the model (a built table is zero
  bytes by definition); the real zero bytes are what the traces check.

## How it was run

- By hand, following Specular's phases (code analysis, confirmation, spec, harness, validation,
  classification), not through its agent pipeline.
- Everything is under `autospec/kovan/`. The `kovan` crate is not modified by the check:
  instrumentation and the stop for D-6 go into private copies.
- TLC, the traces and the reproductions were run on a second machine (16 threads, shared with
  other work; TLC with 4 workers), from a copy of this tree.
- `spec/RESULTS.txt` has the lines of three calls of `check.sh` on one state of the model: the
  largest searches first, then the others, then two configurations again whose file had to be
  corrected. `MC_owed_exit_beside` did not end within its 600 s and was made smaller (a guard
  from before the exit is left out of it), and `MC_seeded_flush_claim_panics` met an invariant
  other than the one it is for, which it now leaves out.
- Line numbers in the model, the instrumentation notes and "Fix" sections are those of
  `20b660f`. `modeling-brief.md`, `analysis-report.md` and entries 1 to 6 of
  `confirmed-bugs.md` describe the code they were written for, `8eba37a`.
- The records that the `specular findings` tool kept of D-1 to D-6 for later runs
  (`spec/persistent-findings/`) were removed with the fixes, as the tool asks for a defect that
  is resolved; they are in the history of this repository. `confirmation/` stays.

## Run it again

```
export TLA2TOOLS=<Specular>/lib/tla2tools.jar COMMUNITY=<Specular>/lib/CommunityModules-deps.jar
cd autospec/kovan/spec
./check.sh 4                                   # every configuration: 61 minutes here, the longest 537 s of its 600
cd ../harness && ./run.sh 3                    # record three traces a scenario
cd ../spec && ./validate.sh ../traces/*.json.gz   # each PASS
./controls.sh ../traces/first_use-1.json.gz ../traces/kept_guard-1.json.gz   # each refused
cd ../repro && cargo test --release --no-fail-fast   # every test passes; D-6's here is a stress of 2 minutes
cd gated && ./run.sh 20                        # D-6 and its control
```

Java 21 or docker is needed for TLC (`run.sh` uses the image `eclipse-temurin:21-jre` when
there is no Java).

## Files

| Path | What |
|---|---|
| `modeling-brief.md`, `analysis-report.md` | the code analysis, of `8eba37a` |
| `defect-ledger.json` | the nine defects, machine-readable: where, how, fixed in which commit, by which tests, checked by which configurations |
| `spec/*.tla` | the model: `kovan_state`, `kovan_firstuse` (the table, the pages, the claim of an ID), `kovan_guard`, `kovan_retire`, `base` (exit, invariants), `MC` (bounds), `Trace` (trace validation) |
| `spec/*.cfg`, `spec/check.sh`, `spec/RESULTS.txt`, `spec/counterexamples/` | the configurations, the batch, its results, the 30 counterexamples one line a step |
| `spec/brief-coverage.md`, `spec/instrumentation-spec.md` | what each configuration covers; each trace event, its line of code and what is checked |
| `harness/` | the instrumentation script, the recorder, the scenarios |
| `traces/` | the 33 traces and the 18 of planted defects, compressed (0.7 MB, 5.8 MB unpacked); `RESULTS.txt` |
| `repro/` | reproductions of the nine defects, controls, `results/tally.txt` |
| `confirmed-bugs.md`, `confirmation/D-*/` | the nine defects in full; for each, how it was found and confirmed |
| `.bug-severity.md`, `.summary-findings.md` | severity and likelihood; the findings in one line each |
