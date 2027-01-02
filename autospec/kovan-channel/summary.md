# Specular check of kovan-channel

Revision checked: `db65b61`, the base of pull request #54 (kovan 0.2.7). The crate's code is
byte for byte the same in kovan 0.2.6 (`7355dc8`). Tool: Specular 1.7.1 (checkout `9544db0b`),
TLC 2026.11.26 (rev 1138302). Crate: `kovan-channel` (the unbounded and bounded flavors, the
rendezvous, `after` and `tick`, the wait lists, the signals, `select!`). Done on 2026-12-24.

## State in pull request #54

| Entry | State | Where |
|---|---|---|
| CH-1 | fixed: a lost exchange is made again while there is room | `kovan-channel/tests/shuttle_channel.rs` (m), `proofs/tla/channel` (`CH_live_async_room`, `CH_mut_async_send_gives_up`) |
| CH-2 | fixed: a rendezvous send waits under its ticket, and a receive wakes the send of the ticket it counts | `kovan-channel/tests/shuttle_channel.rs` (n), (o), (p), `proofs/tla/channel` (`CH_rdv_two`, `CH_rdv_two_try`, `CH_rdv_two_async`, `CH_mut_rdv_ack_one`), `proofs/tla/waitslots` (`WS_ticket`) |
| CH-3 | fixed: a poll that finds its entry queued looks at its signal again once its waker is stored, and wakes that waker when the wakeup went to an earlier one | `kovan-channel/src/waitlist.rs` (four unit tests), `kovan-channel/tests/shuttle_channel.rs` (q), `proofs/tla/channel` (`CH_async_new_waker`, `CH_bounded_async_new_waker`, `CH_rdv_async_new_waker`, `CH_mut_waker_no_recheck`) |
| CH-4 | fixed: the future remembers which waker went to the timer with the due time, and hands it the waker of a poll that brings another | `kovan-channel/tests/timer_new_waker.rs`, `proofs/tla/clock` (`CK_waker`, `CK_waker_tick`, `CK_mut_timer_first_waker`) |
| CH-5 | fixed, by decision: a `select!` that waits makes each arm's channel once, before its first try | `kovan-channel/tests/select_arms.rs`, `pbt/ephyra/tests/select.rs` (`a_select_makes_each_arm_channel_once`) |
| CH-6, CH-7, CH-10 | documented in 0.2.7, fixed in 0.3, by decision: each fix changes what existing `select!` code means or whether it compiles | "What an arm cannot do yet" in the docs of `select!` |
| CH-8 | fixed: the last receiver of a bounded channel drops what is queued, as the unbounded one does | `kovan-channel/tests/ownership.rs` (three tests), `proofs/tla/channel` (`CH_bounded_send_gone`, `CH_mut_bounded_no_drain`) |
| CH-9 | the sends fixed: they pin before they change anything; the drops documented, by decision: the crate documentation names the drops that need a thread ID | `kovan-channel/tests/no_id.rs`, "Drops and thread IDs" in the crate documentation |
| CH-11 | fixed: one read of the due time says whether the channel is over and until when to wait, and `select!` reads the due times before its re-check | `kovan-channel/tests/clock_taken.rs`, `proofs/tla/clock` (`CK_taken_recv`, `CK_taken_async`, `CK_taken_select`, `CK_mut_wait_two_reads`, `CK_mut_poll_over_is_never`, `CK_mut_select_due_last`) |

The model in `spec/` is that of the revision checked; `MC_fix_*`, `clock_fix_*` and
`clock_fixed_*` are its configurations with a suggested fix on. The fix that went into the crate
for CH-2 is not one of them: `ack_all` (a receive wakes every waiting send) is correct and cost a
receive more instructions than the code before it, so a send now waits under its ticket and a
receive wakes that send alone, which costs fewer (`repro/fixes/cost.rs`, one value sent by a
task and taken: 2251.7 instructions before, 2308.5 with `ack_all`, 2168.8 now). That fix is
checked in the repository's models, `proofs/tla/channel` and `proofs/tla/waitslots`, not here.

The reproductions under `repro/` and the scripts beside them are the record of the confirmation
at the revision checked. At the head of this pull request an entry marked fixed no longer
reproduces: the test named in its row holds the code to the fix.

## Result

**The queue and the wait protocol: no defect found for the cases the crate's own models
cover.** One sender or several, receivers that wait, deadlines, tasks, a full channel, a
rendezvous with one sender, `select!` over two channels: the search is complete for small
programs and finds no lost, duplicated or reordered value and no lost wakeup.

**Eleven defects around it**, all reproduced through the public API and all the same in 0.2.6
(`confirmed-bugs.md`). Six are lost wakeups in cases those models leave out: async sends that
race for room (CH-1), a rendezvous with two sends under way (CH-2), a future polled with a
second waker (CH-3, CH-4), a thread with no thread ID (CH-9), an `after` channel with two
receivers (CH-11). Four are in the expansion of `select!` (CH-5, CH-6, CH-7, CH-10). One keeps
values nobody can receive (CH-8).

## What was checked

1. **The code**, all of it (`analysis-report.md`, `modeling-brief.md`): which paths can go wrong,
   which claims of the comments hold, what the crate asks of kovan.
2. **A model**, written from the code (`spec/chan_state.tla`, `chan_queue.tla`, `chan_wait.tla`,
   `chan_block.tla`, `chan_async.tla`, `chan_select.tla`, `base.tla`; `clock.tla` for `after` and
   `tick`): one action for each atomic operation, 118 labels in all. The repository's own models
   (`proofs/tla/channel`, `proofs/tla/waitslots`) were read for their scope only.
3. **Exhaustive search of the code as it is**, no violation, search complete
   (`spec/RESULTS.txt`):

   | Configuration | What | Distinct states | Time |
   |---|---|---|---|
   | `MC_queue` | the list alone: sends, receives, `is_empty` | 15,225 | 5 s |
   | `MC_recv`, `MC_recv_three` | receivers that wait, two and three | 308,393; 725,346 | 44 s; 130 s |
   | `MC_disc`, `MC_gone` | the last sender's drop; the last receiver's | 384,423; 18,264 | 45 s; 5 s |
   | `MC_until` | a receive with a deadline | 118,348 | 14 s |
   | `MC_task`, `MC_task_again` | `recv_async`, polled once and again | 93,450; 7,631 | 12 s; 4 s |
   | `MC_full`, `MC_full_gone`, `MC_full_disc` | a full bounded channel, with either end going | 20,311; 81,133; 50,785 | 6 s; 12 s; 10 s |
   | `MC_full_task`, `MC_full_task_again` | `send_async` on a full channel | 62,852; 9,175 | 10 s; 4 s |
   | `MC_rendezvous`, `MC_rendezvous_task`, `MC_rendezvous_gone` | a rendezvous with one sender | 6,834; 13,706; 1,626 | 3 s; 5 s; 2 s |
   | `MC_select`, `MC_select_pass`, `MC_select_same`, `MC_select_disc` | `select!` over two channels | 1,162,966; 189,943; 1,314,384; 75,403 | 133 s; 22 s; 127 s; 11 s |
   | `MC_chunks` | a wait list that grows a second chunk | 55,212 | 9 s |
   | `clock_tick`, `clock_select_tick`, `clock_never` | a tick; a tick in `select!`; an `after` never due | 252,872; 3,414; 364 | 6 s; 2 s; 1 s |

4. **The defects in the model.** For each of CH-1, CH-2, CH-3, CH-4, CH-8 and CH-11 a small
   configuration of the code as it is that violates `NoLostWakeup` (CH-8: `NothingKept`), and the
   same with the suggested fix on, which completes: `MC_hunt_*` and `MC_fix_*`, `clock_hunt_*` and
   `clock_fix_*` (the states of each pair are in `confirmed-bugs.md`). `MC_hunt_rendezvous_swap`
   is a change that does not fix CH-2. With the fixes on, an `after` with several receivers
   passes: `clock_fixed_after` (130,880 states), `_select` (83,923), `_no_timer` (2,245),
   `_two_tasks` (24,940).
5. **Progress** under a fair schedule: `MC_live_recv`, `MC_live_close`, `MC_live_full`,
   `MC_live_rendezvous`, `MC_live_task` complete (434 to 62,925 states); two with a defect
   planted violate the temporal property, as they should.
6. **Checks of the checks.** 25 configurations with a defect planted in the model, each caught by
   the invariant it should violate (`MC_planted_*`, `clock_planted_*`), and three premises: the
   runs of a case do get to their end, so the invariants stated at rest are not vacuous
   (`MC_premise_done` and `clock_premise_done` violate `NeverDone`, as they must), and a bound on
   a wait list's slots that is too tight is noticed (`MC_premise_one_chunk`).
7. **Recorded runs of the real code** (`traces/`, `harness/`). A private copy of the crate is
   instrumented at the same steps. 162 traces of 54 scenarios, 20,445 events: every one is a
   behaviour of the model from its first event to its last, with every invariant checked, and
   all 118 labels occur (`harness/trace-coverage.md`).
8. **Negative controls of the trace check** (`traces/RESULTS.txt`): 62 tampered copies of traces
   of 11 scenarios (`spec/tamper.py`), and 18 traces of the code with one of nine defects planted.
   All 80 are refused.

Random walks through larger programs, stopped after 180 s: `MC_walks_queue`, `MC_walks_full`,
`MC_walks_rendezvous`, `MC_walks_select` (about 2.0 to 3.0 million states each). None found a
violation. Walks can find a violation; they do not show there is none.

`spec/RESULTS.txt` has every one of the 88 configurations: what it found, what it was expected
to find, its distinct states and its seconds (1,734 s in all, on 8 workers).

## The defects

All eleven are in `confirmed-bugs.md` with trigger, root cause, reproduction and a suggested
fix. Short form:

| | What | Where | Needs | Reproduced |
|---|---|---|---|---|
| CH-1 | A `send_async` waits although the channel has room | `flavors/bounded.rs:333-353` | several async sends at once | 20/20 |
| CH-2 | A rendezvous send stays parked after its value was taken | `flavors/bounded.rs:509-521`, `waitlist.rs:287-336` | two sends under way and a receive held up | 20/20 at chosen points and under a scheduler; 0 in 120 s of free-running threads |
| CH-3 | A pending future polled with another waker loses its wakeup | `waitlist.rs:442-454` | a second waker, a wakeup within a few instructions, a second receiver | 20/20 |
| CH-4 | An awaited `after` or `tick` wakes only the waker of its first poll | `flavors/bounded.rs:732-737` | a timer installed and a second waker | 20/20 |
| CH-5 | A timeout made in place in a `select!` never fires | `select.rs:96`, `134-135`, `181` | normal use | 20/20 |
| CH-6 | `break` and `continue` in an arm act on the macro's loop | `select.rs:45-56`, `93-197` | normal use | 20/20 |
| CH-7 | `select!` drops a message its arm's pattern does not match | `select.rs:48`, `96`, `110` | a pattern that can fail | 20/20 |
| CH-8 | A bounded channel keeps queued values after its last receiver | `flavors/bounded.rs:122-135` | normal use | 20/20 |
| CH-9 | A panic for want of a thread ID leaves a slot reserved, or waiters untold | `flavors/bounded.rs:207-218`, `333-348` | every thread ID in use | 20/20 |
| CH-10 | Four names of `select!` hide the caller's own | `select.rs:77-79` | a body that uses one of them | compile error, 20/20 |
| CH-11 | A receive on an `after` waits for good once another receiver took the message | `flavors/clock.rs:145-166`, `flavors/bounded.rs:726-743`, `select.rs:162-190` | two receivers of one `after` | 20/20 (`select!` on 0.2.6: 19/20) |

Every count is the same on 0.2.6 but the one named. CH-11 came from a configuration that was
expected to pass. Severity and likelihood: `.bug-severity.md` (nine High, CH-8 Medium, CH-10
Low).

The fixes of CH-5, CH-6, CH-7 and CH-10 change the macro for code that exists: an arm's
expression evaluated once keeps its temporaries alive across the wait; a `break` in an arm would
leave the caller's loop; a pattern that can fail would not compile; an arm that names `Arc`,
`Ordering`, `fence` or `Signal` without importing it would not compile. The maintainer decided
(2026-12-28): CH-5 is fixed in 0.2.7 (an arm that takes a lock in its expression and waited did
not return in 0.2.6, so no program that worked changes), the other three are documented in
0.2.7 with the way around each and fixed in 0.3.

## Limits

- **Bounds.** Small programs over one or two channels (the cases of `spec/MC_cases.tla` and of
  `spec/clock.tla`), one wait list chunk but in `MC_chunks`. Anything larger is random walks
  only.
- **Sequential consistency.** Every step is one atomic step of a sequentially consistent memory.
  The memory orderings are not checked here.
- **Recorded runs** are of x86-64: they check the protocol, not the orderings, and only the
  interleavings that happened.
- **kovan is taken at its word**: a guard protects what was loaded under it, a retired node is
  freed once. That is the subject of `../kovan/`.
- **Not modeled**: the expansion of `select!` as text (CH-5, CH-6, CH-7, CH-10: tests only), a
  panic (CH-9: a test only), the build without `std`, the features `recycle` and `shuttle`.
- **"For good"** is what the code says and the model shows; the tests give up after five seconds.
- **CH-2 on free-running threads** was not met in 120 s (13,424,922 rounds): the tests that show
  it hold threads at chosen points or run under a scheduler.
- **The suggested fixes** were not in the crate at the revision checked. Those for the rendezvous
  were run on private copies (`repro/fixes/`).

## How it was run

- By hand, following Specular's phases (code analysis, spec, harness, validation, confirmation,
  classification), not through its agent pipeline.
- Everything is under `autospec/kovan-channel/`. The crate is not modified by the check: the
  instrumentation, the planted defects and the candidate fixes go into private copies.
- TLC and the Rust runs were done on a second machine (16 threads, Linux x86-64, shared with
  other jobs).

## Run it again

```
export TLA2TOOLS=<Specular>/lib/tla2tools.jar COMMUNITY=<Specular>/lib/CommunityModules-deps.jar
cd autospec/kovan-channel/spec
./check.sh 8                                   # all 88 configurations: 29 minutes of TLC here
cd ../harness && ./run.sh 3                    # record three traces a scenario of the instrumented code
cd ../spec && ./validate.sh ../traces/*.json   # each PASS
./controls.sh                                  # each refused
cd ../repro && ./tally.sh 20                   # the tests of CH-1 to CH-11 fail: the reproduction
```

Java 21 is needed for TLC.

## Files

| Path | What |
|---|---|
| `modeling-brief.md`, `analysis-report.md`, `defect-ledger.json` | the code analysis |
| `spec/*.tla` | the model: `chan_state` (constants, state), `chan_queue` (the list), `chan_wait` (wait lists and signals), `chan_block`, `chan_async`, `chan_select` (the operations), `base` (the next step, the invariants), `MC_cases` (programs and bounds), `clock` (`after` and `tick`), `Trace`, `ClockTrace` (trace validation) |
| `spec/*.cfg`, `spec/configurations.txt`, `spec/configs.py`, `spec/check.sh`, `spec/RESULTS.txt`, `spec/counterexamples/` | configurations and what writes them, the batch, its results, the counterexamples one line a step |
| `spec/brief-coverage.md`, `spec/instrumentation-spec.md` | what each configuration covers and what none does; each trace event, its line of code and what is checked |
| `harness/` | the instrumentation script, the recorder, the scenarios, `trace-coverage.md` |
| `traces/` | the 162 traces, `RESULTS.txt` with the 80 refused controls |
| `repro/` | reproductions of CH-1 to CH-11, their controls, `shuttle/`, `results/tally.txt`; `fixes/`, candidate fixes of CH-2 as patches of a private copy |
| `confirmed-bugs.md`, `confirmation/CH-*/` | the eleven defects in full; a note and a machine-readable record for each |
| `.bug-severity.md`, `.summary-findings.md` | severity and likelihood; the findings in one line each |
