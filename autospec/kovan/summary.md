# Specular check of kovan pull request #53

Revision checked: `8eba37a` (branch `perf/first-use`, kovan 0.2.7) against kovan 0.2.6
(`7355dc8`). Tool: Specular 1.7.1 (checkout `9544db0b`), TLC 2026.11.26 (rev 1138302). Crate: `kovan`
(the core). Done on 2026-12-23.

## Result

**The lines the pull request changes: no defect found.** The pull request changes one
library file, `kovan/src/slot.rs` (the first use: the table built as zero bytes in its
allocation, a page of slots written in place and published, `global()`), and one comment
line of `lib.rs`. That code was modeled step by step, searched exhaustively for three
threads, and checked against 12 recorded runs of the real code, bytes included.

**Six defects in code the pull request does not change**, all present in 0.2.6 and all
reproduced on real code: five in `kovan/src/guard.rs`, one in `alloc_tid` of
`kovan/src/slot.rs`. They are in `confirmed-bugs.md`. None is fixed at the revision checked.

## What was checked for the pull request's code

1. **A model of the first use**, one action for each atomic step of the code
   (`spec/kovan_firstuse.tla`): the load, the build and the compare-exchange of the table;
   the load of a page pointer, the allocation of a page, the three writes of each of its
   groups (zero the bytes, the word pairs, the words of the help states), the
   compare-exchange that publishes it, the loser freeing its own; the claim of a released
   ID and of a fresh one.
2. **Exhaustive search** (`spec/RESULTS.txt`), no violation, search complete:

   | Configuration | What | Distinct states | Time |
   |---|---|---|---|
   | `MC_hunt_firstuse` | three threads race the first use; 4 IDs, 2 pages of 2 groups | 14,355,151 | 443 s |
   | `MC_hunt_firstuse_scan` | a retiring thread's scan beside the build of the second page; two threads | 1,270,582 | 27 s |
   | `MC` | two threads, every operation once, one retires and flushes | 10,377,119 | 233 s |
   | `MC_hunt_exit` | two threads, exit and sections after it, spare IDs | 1,850,243 | 43 s |

   Checked in every state: one table, never freed, every thread has the published one
   (`TableOne`); no ID or page before a table (`TableZeroUntilPublished`); a published page
   has every byte written and is never replaced or freed (`PageWholeWhenPublished`); an ID
   is handed out only once its page is published, so a scan never reaches a missing page
   (`PageBeforeId`); no two threads hold one ID (`IdUnique`); and the reservation, reclamation
   and exit invariants (`spec/brief-coverage.md`).
3. **Checks of the checks.** Seven defects planted in the model, one at a time (a plain
   store for each compare-exchange, a group not zeroed, a page one group short, an ID
   before its page, a stale claim): each is caught by the invariant it should violate
   (`MC_seeded_*`).
4. **Recorded runs of the real code** (`traces/`, `harness/`). A private copy of the crate
   is instrumented at the same steps; four scenarios (three threads racing the first use,
   IDs reused across a wave of exits, 131 threads with the second page built under a race,
   sections after the exit), three runs each. All 12 traces are behaviours of the model:
   22,662 events of 429 threads, every one matched (`traces/RESULTS.txt`). What the code
   was seen to do in them:

   | Step of the pull request's code | Seen | Checked on the real bytes |
   |---|---|---|
   | table built | 19 (12 published, 7 lost the race and dropped) | all 19: no byte that is not zero before publication |
   | page built | 34 (15 published, 19 lost and freed) | all 34: 128 of 128 groups whole at the compare-exchange |
   | group written | 4,352 | every one: all bytes zero after the first write, the word pairs after the second, every word and every byte between words after the third |
   | fresh ID compare-exchange | 448 (28 lost) | the model's `next_tid` agrees at each |
   | released ID claimed | 15 | the released set agrees at each |

   Each thread first fills and frees memory of a page's and the table's size, so the
   allocator hands the code memory that is not zero: the byte checks would see a byte the
   code did not write.
5. **Negative controls of the trace check** (`traces/RESULTS.txt`): 14 copies of a passing
   trace with one observation changed, one event removed or two swapped, and 6 traces of
   the code with a defect planted (a group not zeroed, a page one group short, an ID
   handed out before its page). All 20 are refused, each at the step that was changed.

## The defects

All six are in `confirmed-bugs.md` with trigger, root cause, reproduction and a suggested
fix (none tested). Short form:

| | What | Where | Needs | Reproduced |
|---|---|---|---|---|
| D-1 | After a `pin()` that panicked for lack of a thread ID and was caught, the thread's later guards protect nothing: a value is freed under a live guard | `guard.rs:631-643` | a thread-ID panic, caught | public API, 20/20 |
| D-2 | A guard kept in a thread-local destroyed after kovan's exit no longer protects what it loads | `guard.rs:1827-1830` | a guard stored in a thread-local | public API, 20/20 |
| D-3 | Dropping a guard from before the exit ends a section started after it, under its live guard | `guard.rs:437-445` | D-2's setup and a second section in a destructor | public API, 20/20 |
| D-4 | After a `flush()` that panicked for lack of an ID and was caught, later flushes do nothing | `guard.rs:1784-1785` | a thread-ID panic, caught twice | public API, 20/20 |
| D-5 | A thread that retired while no ID was to be had aborts the process when it exits | `guard.rs:1821-1823` | a thread-ID panic in a retire, caught | public API, 20/20 |
| D-6 | Once all 65,536 IDs have been handed out, a claim can panic "exceeded maximum thread count" with an ID free | `slot.rs:789-813` | every ID handed out once, then a narrow race | one stop added to a private copy, 20/20; unmodified crate, stress: 0/1 |

Every count is the same on 0.2.6. D-1 to D-5 were first seen by reading the code; the model
checker reaches D-1, D-2, D-3 and D-5 (`spec/counterexamples/`). D-6 was found by the model
checker in a configuration that was expected to pass. Severity and likelihood:
`.bug-severity.md`.

## Limits

- **Bounds.** The exhaustive results hold for the sizes searched (two or three threads, up
  to four IDs, pages of one or two groups, one retired value). The traces use the real
  sizes (128 groups a page, 64 IDs a word).
- **Sampled, not searched to the end.** An ID handed from an exited thread to another
  beside a retire (three threads), a section after the exit beside a retire, and a scan
  beside three threads' first use: random walks only (`MC_sim_handover`: 10,889,649 states
  in 135,375 walks; `MC_sim`: 10,330,790 states in 49,111 walks; no violation). Walks can
  find a violation; they do not show there is none.
- **Sequential consistency.** The model has one order of all steps. Memory orderings
  (`Relaxed`, `Acquire`, the `SeqCst` fences) are not checked by it; the repository's Miri,
  loom and shuttle runs are the tools for that.
- **Not modeled**: the helping slow path and escalation (the harness refuses a run that
  enters them; none did), `in_reclaim` and destructors that call kovan, the `recycle`
  feature, a retire after the exit is over. D-4 is therefore confirmed by reproduction only.
- **Not validated against traces**: retirement and reclamation (retire, scan and insert,
  traversal, free, flush, epoch advance) are in the model and model-checked, with no hook
  in the code. Four hooks were never reached in the recorded runs: the cold load path
  (`ColdStoreEra`, `ColdLoadPtr`, `ColdReadEpoch`) and `UpdReadEpoch` (the epoch read again
  after it moved: no run retired anything).
- **Other crates** (map, channel, queue, stm, mvcc): not covered.
- `TableZeroUntilPublished` cannot fail by construction in the model (a built table is
  zero bytes by definition); the real zero bytes are what the traces check.

## How it was run

- By hand, following Specular's phases (code analysis, confirmation, spec, harness,
  validation, classification), not through its agent pipeline.
- Scope: the core crate, centred on the pull request's first-use code, with the
  reservation and reclamation code that uses the slot table.
- Everything is under `autospec/kovan/`. The `kovan` crate is not modified by the check:
  instrumentation and the stop for D-6 go into private copies.
- TLC and the Rust runs were done on a second machine (16 threads); the checksums of the
  58 spec, harness and reproduction files there were compared with this tree before
  collecting.
- `persistent-findings-context.json` and `spec/persistent-findings/` are written by the
  `specular findings` tool (the six findings with copies of their evidence, for a later
  Specular run to look up). The first holds the path of the checkout and is ignored by git.

## Run it again

```
export TLA2TOOLS=<Specular>/lib/tla2tools.jar COMMUNITY=<Specular>/lib/CommunityModules-deps.jar
cd autospec/kovan/spec
./check.sh 12                                  # all 21 configurations: 22 minutes of search here
cd ../harness && ./run.sh 3                    # record 12 traces of the instrumented code
cd ../spec && ./validate.sh ../traces/*.json   # each PASS
./controls.sh ../traces/first_use-1.json       # each refused
cd ../repro && cargo test --release --no-fail-fast   # D-1 to D-5 fail: that is the reproduction
cd gated && ./run.sh 20                        # D-6 and its control
```

Java 21 or docker is needed for TLC (`run.sh` uses the image `eclipse-temurin:21-jre`
when there is no Java).

## Files

| Path | What |
|---|---|
| `modeling-brief.md`, `analysis-report.md`, `defect-ledger.json` | the code analysis |
| `spec/*.tla` | the model: `kovan_state`, `kovan_firstuse` (the pull request's code), `kovan_guard`, `kovan_retire`, `base` (exit, invariants), `MC` (bounds), `Trace` (trace validation) |
| `spec/*.cfg`, `spec/check.sh`, `spec/RESULTS.txt`, `spec/counterexamples/` | configurations, the batch, its results, the 15 counterexamples one line a step |
| `spec/brief-coverage.md`, `spec/instrumentation-spec.md` | what each configuration covers; each trace event, its line of code and what is checked |
| `harness/` | the instrumentation script, the recorder, the scenarios |
| `traces/` | the 12 traces, the 6 traces of planted defects, `RESULTS.txt` |
| `repro/` | reproductions of D-1 to D-5 (public API) and of D-6 (`gated/`), controls, `results/tally.txt` |
| `confirmed-bugs.md`, `confirmation/D-*/` | the six defects in full; a note and a machine-readable record for each |
| `.bug-severity.md`, `.summary-findings.md` | severity and likelihood; the findings in one line each |
