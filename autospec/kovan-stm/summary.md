# Specular check of kovan-stm

Revision checked: `8eba37a` (branch `perf/first-use`, pull request #53, kovan 0.2.7). The
sources of this crate are byte for byte those of kovan 0.2.6 (`7355dc8`). Tool: Specular 1.7.1
(checkout `9544db0b`), TLC 2026.11.26 (rev 1138302). Crate: `kovan-stm` (`transaction.rs`,
`lib.rs`, `var.rs`, `node.rs`, `errors.rs`). Done on 2026-12-23 and 24.

## State in pull request #54

| Entry | State | Where |
|---|---|---|
| STM-1, STM-2 | fixed: a commit publishes and unlocks every variable, then retires what it replaced | `kovan-stm/tests/commit_order.rs`, `proofs/tla/stm` (step `RT`, property `RetireUnlocked`) |
| STM-3 | fixed: one version clock for the process | `kovan-stm/tests/engines.rs` |
| STM-4 | documented, by decision: a closure must not run a transaction that stores what it reads | the crate documentation of `kovan-stm` |
| STM-5 | fixed: every hook runs when one panics | `kovan-stm/tests/hooks.rs` |

The model in `spec/` has the commit's order of the revision checked (retire under the locks);
`MC_repair_retire_last*` are its configurations of the order the code has now.

The reproductions under `repro/` and the scripts beside them are the record of the confirmation
at the revision checked. At the head of this pull request an entry marked fixed no longer
reproduces: the test named in its row holds the code to the fix. Where a script builds kovan
without `std` through `default-features = false`, that was the way at the revision checked; the
std-free build is now the `no-std` feature (`default-features = false, features = ["no-std"]`).

## Result

**The protocol: no defect found.** The steps of a transaction (begin, a validated load, the
locks, the clock, the validation, the publication, the unlock, the ways to fail) were modeled one
by one and searched to the end for small programs. Within those bounds:

- committed transactions are serializable, in an order that keeps two that did not overlap in
  the order they ran;
- no attempt sees values of two different states, whether it commits or not (opacity);
- no update is lost, a failed attempt leaves nothing behind, and no lock outlives its commit.

**Five defects around it**, all reproduced through the public API and all the same in 0.2.6
(`confirmed-bugs.md`). They need something the protocol did not think of: a destructor that runs
a transaction inside a commit (STM-1), a panic inside a commit (STM-2), one variable used with
two engines (STM-3), a transaction started in another one's closure (STM-4), a commit hook that
panics (STM-5). None is fixed at the revision checked.

**Progress.** The crate promises none in writing. What it has: commits never deadlock, because
an attempt gives up when it meets a lock and never waits while it holds one. It is not
non-blocking: a thread stopped inside a commit blocks everybody on the variables it has locked.
Two transactions that each read what the other stores can abort each other for good, and a long
read-only one can be starved; both are shown in the model, and the back-off makes them unlikely
in practice, not impossible.

## What was checked

1. **The code**, all of it (`analysis-report.md`, `modeling-brief.md`): which paths can go wrong,
   which claims of the comments hold, what the crate asks of kovan and where the core's findings
   touch it.
2. **A model**, written from the code (`spec/stm_state.tla`, `stm_run.tla`, `stm_commit.tla`,
   `base.tla`): 19 actions, one for each atomic operation, and for each place where user code
   (a closure, a destructor, a hook) takes over. The repository's own model (`proofs/tla/stm`) was
   read for its scope only. 15 safety invariants and one liveness property.
3. **Exhaustive search**, no violation, search complete (`spec/RESULTS.txt`):

   | Configuration | What | Distinct states | Time |
   |---|---|---|---|
   | `MC` | two threads, two variables; one attempt against two of any closure, which may also fail or panic | 1,177,960 | 43 s |
   | `MC_two_each` | two threads, two attempts each of five kinds of closure | 833,438 | 43 s |
   | `MC_three` | three threads, two variables, one attempt each of any closure | 1,368,053 | 74 s |
   | `MC_vars3` | two threads, three variables, one attempt each of any closure | 319,854 | 14 s |
   | `MC_unreduced` | the same, with every order of the steps (elsewhere a step that touches nothing shared goes first) | 376,306 | 17 s |
   | `MC_three_vars3` | three threads, three variables, one attempt each of five kinds of closure | 331,523 | 23 s |
   | `MC_reread` | one attempt against two, three loads each, also of a variable loaded before | 1,299,231 | 73 s |
   | `MC_swallow` | one attempt against two; a closure may go on after a refused load, and return `Ok` | 1,330,952 | 80 s |
   | `MC_nested_apart` | a transaction inside a closure, on a variable no outer one uses | 2,746,013 | 101 s |

4. **Memory orderings**: a second, smaller model of the protocol with the orderings the code
   writes, on the memory of C11 and Rust without load buffering (`spec/weak.tla`):

   | Configuration | What | Distinct states | Time |
   |---|---|---|---|
   | `weak` | two threads, one attempt each of any closure | 8,445 | 2 s |
   | `weak_two` | two threads, one attempt against two | 621,581 | 17 s |
   | `weak_tell` | threads that tell each other, outside the STM, that a transaction is over | 1,372 | 1 s |
   | `weak_observers` | two threads store one variable each, two others read both | 126,480 | 10 s |

   Weakened to `Relaxed` one at a time, seven orderings break an invariant (`weak_needs_*`); the
   acquire half of the lock and that of the swap break one only together.
5. **Progress** under a fair schedule:

   | Configuration | What | Result | Distinct states | Time |
   |---|---|---|---|---|
   | `MC_live_update` | three threads add to one variable | every one commits | 5,397 | 2 s |
   | `MC_live_transfer` | two threads read and store the same two variables | every one commits | 814 | 1 s |
   | `MC_live_ring` | three transactions whose variables overlap pairwise | every one commits | 39,993 | 8 s |
   | `MC_live_onesided` | one reads what the other stores | every one commits | 340 | 1 s |
   | `MC_live_cross` | each reads what the other stores | they can abort each other for good | 660 | 2 s |
   | `MC_live_starved_reader` | one reads two variables another thread stores again and again | the reader can starve | 1,446 | 1 s |

6. **What the findings leave intact.** The same search with the situation of a finding allowed
   and without the invariant it breaks: a destructor's transaction hangs and corrupts nothing
   (`MC_rest_dtor_in_commit`, 223,256 states), nobody sees half of a commit that a panic
   left (`MC_rest_dtor_panic`, 850,688), the locks and the nodes do not depend on the engine
   (`MC_rest_engines`, 675,304), and a transaction inside a closure disturbs only the one
   around it (`MC_rest_nested`, 843,244).
7. **The repair proposed for STM-1 and STM-2** (publish everything, then retire), in the model
   only: `MC_repair_retire_last` (1,535,004 states), `_live` (11,270), `_panic`
   (1,046,792): no violation.
8. **Checks of the checks.** 19 configurations with a defect planted in the model, at least one
   for every invariant but two, each caught by the invariant it should violate (`MC_seeded_*`). The
   two others (NoSelfDeadlock, NoSelfDoom) are violated by the code as it is.
9. **Recorded runs of the real code** (`traces/`, `harness/`). A private copy of the crate is
   instrumented at the same steps. Five scenarios (moves between variables, write skew, write sets
   that overlap pairwise, every way a closure can end, transactions in closures and in
   destructors), three runs each: all 15 traces are behaviours of the model, with every invariant
   checked. Four more runs take the path of STM-1 to STM-4 in the unchanged code: each is a
   behaviour of the model and violates the invariant of its finding and no other. Together
   26,991 events; all 19 actions occur (`harness/trace-coverage.md`).
10. **Negative controls of the trace check** (`traces/RESULTS.txt`): 125 copies of a passing trace
    with one observation changed, one event removed or two swapped, and 14 traces of the code with
    one of seven defects planted. All 139 are refused.

Random walks through larger programs (three threads, three variables, up to six and nine
attempts), stopped after 240 s: `MC_sim` (1,063,603 states in 757 walks) and
`MC_sim_inner` (434,762 states in 271 walks). Neither found a violation. Walks can find
a violation; they do not show there is none. `MC_sim_inner` was run again after the batch: its
first run asked for NoSelfDoom too, which its closures can violate, and that is STM-4.

`spec/RESULTS.txt` has every one of the 67 configurations: what it found, what it was
expected to find, its distinct states and its seconds. Each has a limit of at most ten minutes;
only the two walks were stopped by theirs.

## The defects

All five are in `confirmed-bugs.md` with trigger, root cause, reproduction and a suggested fix.
Short form:

| | What | Where | Needs | Reproduced |
|---|---|---|---|---|
| STM-1 | A destructor that kovan runs inside a commit starts a transaction on a variable that commit has locked: both hang, and so does everybody on those variables | `transaction.rs:67-83`, `357-359` | a value whose destructor runs a transaction | public API, 20/20; a plain program of four threads, 20/20 |
| STM-2 | A panic inside a commit leaves variables locked for good and part of the transaction published | the same | kovan without `std` and a destructor that panics, or no thread ID left and the first panic caught | public API, 20/20 each way |
| STM-3 | One variable, two engines: a store is lost, a committed transaction has read a torn state, a lone transaction never commits | `lib.rs:31-45`, `182-185`; `transaction.rs:195`, `301`, `343` | two `Stm` in one program sharing a variable | public API, 20/20 each |
| STM-4 | A closure that runs another transaction on a variable it reads: the outer one never commits, the inner one is repeated for good | `lib.rs:115-180` | a transaction inside a closure | public API, 20/20 |
| STM-5 | A commit hook that panics drops the hooks after it, though the transaction has committed | `transaction.rs:364-367` | a hook that panics | public API, 20/20 |

Every count is the same on 0.2.6. All five were first seen by reading the code; the model
checker reaches STM-1 to STM-4 (`spec/counterexamples/`). STM-1 and STM-2 have one fix. STM-3 and
STM-4 are choices for the operator: each option has a cost (`confirmed-bugs.md`). Severity and
likelihood: `.bug-severity.md`.

STM-3 is what the pull request's proof-coverage audit calls F-6. The audit found the torn read by
reading, with no run behind it. It is confirmed, and there are two more effects: a lost store, and
a transaction that never commits. The audit also names the first way to STM-2, among what no model
covers (G12); it is confirmed too.

**STM-2 and builds without `std`.** With `std`, kovan catches the panic of a destructor, and
kovan-stm always turns `std` on today. A kovan-stm that can be built without it opens the first way
to STM-2. The fix should come first.

**Where the core's findings touch this crate**: `analysis-report.md`, "Where the crate relies on
contracts the core's findings break". D-1 is the one that matters: after a caught thread-ID panic,
later transactions of that thread read nodes nothing protects.

Observations that are no defects (a comment that is wrong in its first half and needs a
condition in its second, nodes allocated with the locks held, hooks run under the attempt's
guard, a dependency nothing uses): `analysis-report.md`.

## Limits

- **Bounds.** The searches cover two threads with one and two attempts (two each for five kinds of
  closure), or three threads with one; two or three variables; two loads an attempt (three where
  loads repeat); one inner transaction or one destructor's transaction. Anything larger is random
  walks only.
- **Sequential consistency in the main model.** The orderings are checked in `weak.tla`, on two
  threads with up to three attempts in all or four threads that store one variable or read two,
  without nested transactions, destructors, engines or hooks, and without load buffering.
- **Recorded runs** are of x86-64 with a fence around every operation: they check the protocol, not
  the orderings, and only the interleavings that happened.
- **kovan is taken at its word**: a guard protects what was loaded under it, a retired value is
  dropped once. That is the subject of `../kovan/`.
- **Not modeled**: STM-5 and other panics of hooks, the back-off, the features `recycle` and
  `shuttle`, the reference counts (that a variable can go away, and that its address is not used
  again while an attempt knows it, was checked by reading), the clone of a value.
- **Progress** is shown for four programs of two or three threads, under a schedule that lets every
  thread go on, and for closures that end.
- **"For good"** in STM-1 to STM-4 is what the code says and the model shows; the tests give up after
  two seconds.
- **The suggested fixes** are not in the crate. Two of the three for STM-3 were written as patches,
  tested and measured on a private copy (`repro/engines/`). The others were neither tested in code
  nor measured.

## How it was run

- By hand, following Specular's phases (code analysis, spec, harness, validation, confirmation,
  classification), not through its agent pipeline.
- Everything is under `autospec/kovan-stm/`. The crate is not modified by the check: the
  instrumentation, the planted defects, the build without `std` and the two patches for STM-3 go
  into private copies.
- TLC and the Rust runs were done on a second machine (16 threads, Linux x86-64).
- `persistent-findings-context.json` and `spec/persistent-findings/` are written by the
  `specular findings` tool (the five findings with copies of their evidence, for a later Specular
  run to look up). The first holds the path of the checkout and is ignored by git.

## Run it again

```
export TLA2TOOLS=<Specular>/lib/tla2tools.jar COMMUNITY=<Specular>/lib/CommunityModules-deps.jar
cd autospec/kovan-stm/spec
./check.sh 4                                   # all 67 configurations: 22 minutes here
cd ../harness && ./run.sh 3                    # record 15 traces of the instrumented code
FINDINGS=1 ./run.sh 1; FINDINGS=1 STD_FREE=1 ./run.sh 1   # and the four runs of the findings
cd ../spec && ./validate.sh ../traces/*.json   # each PASS
./findings.sh                                  # each as-expected
./controls.sh ../traces/skew-1.json            # each refused
cd ../repro && ./tally.sh 20                   # the tests of STM-1 to STM-5 fail: the reproduction
engines/run.sh                                 # two fixes of STM-3 on a private copy: 10 minutes here
```

Java 21 or docker is needed for TLC (`run.sh` uses the image `eclipse-temurin:21-jre` when there
is no Java).

## Files

| Path | What |
|---|---|
| `modeling-brief.md`, `analysis-report.md`, `defect-ledger.json` | the code analysis |
| `spec/*.tla` | the model: `stm_state` (constants, state), `stm_run` (begin, closure, loads), `stm_commit` (commit, aborts, destructors), `base` (the next step, the invariants), `MC` (programs and bounds), `Trace` (trace validation); `weak`, the protocol with memory orderings |
| `spec/*.cfg`, `spec/check.sh`, `spec/RESULTS.txt`, `spec/counterexamples/` | configurations, the batch, its results, the counterexamples one line a step |
| `spec/bug-report.md`, `spec/findings.json`, `spec/changelog.md` | what the model checker found; what changed in the model and why |
| `spec/brief-coverage.md`, `spec/instrumentation-spec.md` | what each configuration covers and what none does; each trace event, its line of code and what is checked |
| `harness/` | the instrumentation script, the recorder, the scenarios, `trace-coverage.md` |
| `traces/` | the 15 traces, the 4 runs of the findings, the 14 traces of planted defects, `RESULTS.txt` |
| `repro/` | reproductions of STM-1 to STM-5, their controls, `std_free/`, `results/tally.txt`; `engines/`, two fixes of STM-3 as patches, what the tests say with them and what they cost |
| `confirmed-bugs.md`, `confirmation/STM-*/` | the five defects in full; a note and a machine-readable record for each |
| `.bug-severity.md`, `.summary-findings.md` | severity and likelihood; the findings in one line each |
