# Brief coverage

Where each entry of `../modeling-brief.md` shows up in the spec. What a configuration enables is
read from the configuration files (`configs.py` writes them from `configurations.txt`), not from
memory. The cases are the programs of `MC_cases.tla` and of `clock.tla` (`This`).

## Scenarios (brief, section 2)

| Scenario | Configurations | Notes |
|---|---|---|
| 1. Register against wake | `MC_recv`, `MC_recv_three` (three receivers that wait), `MC_disc`, `MC_until`, `MC_task`, `MC_task_again`, `MC_full`, `MC_full_gone`, `MC_full_disc`, `MC_full_task`, `MC_full_task_again`, `MC_rendezvous*`, `MC_chunks`, `MC_select*`; as a temporal property `MC_live_*`; the planted defects of the protocol (`no_recheck`, `notify_first`, `count_late`, `keep_entry`, `takeover_live`, `disc_one`, `cell_open`, `waker_drop`) | Threads and tasks, on the receivers' list, the senders' and the acks. A second chunk of slots is linked in `MC_chunks` (one slot a chunk). |
| 2. A wakeup given to a waiter that cannot use it | `MC_hunt_rendezvous_ack`, `MC_hunt_rendezvous_async`, `MC_hunt_rendezvous_turns` (CH-2), `MC_hunt_new_waker` (CH-3), each with its `MC_fix_*`; `MC_planted_no_pass_on`, `MC_planted_select_keeps` | `MC_hunt_rendezvous_swap` is a change that does not mend CH-2: the two counters of `try_recv` in the other order (`ack_swap`). |
| 3. A wait that begins while its condition holds | `MC_hunt_send_async_room` (CH-1), `MC_fix_send_async_room` | |
| 4. The queue: loss, duplication, order, capacity, disconnection | `MC_queue`, `MC_disc`, `MC_gone`, `MC_full*`; `MC_hunt_kept_values` (CH-8), `MC_fix_kept_values`; the planted `head_store`, `link_front`, `link_store`, `pass_tail`, `retire_new`, `cap_off`, `no_last_look` | |
| 5. `select!` | `MC_select`, `MC_select_pass`, `MC_select_same` (one channel in both arms), `MC_select_disc`; `MC_planted_select_two`, `MC_planted_select_keeps` | The defects of the macro's expansion (CH-5, CH-6, CH-7, CH-10) are not interleavings: tests only. |
| 6. The timer flavors | the `clock_*` configurations | CH-4 and CH-11, each found and then gone with its suggested fix. |
| 7. Shared state changed before a step that can panic | none | Sequential: CH-9 is a test only. |

One finding came from a configuration that was expected to pass: the first `clock_after` (an
`after` with a receiver that waits and one that tries) violated `NoLostWakeup`. The three
`clock_hunt_taken_*` configurations are the small ones kept for it (CH-11), and the
configurations of an `after` with several receivers now run with its suggested fix on
(`clock_fixed_*`), since the code as it is cannot pass them.

## Invariants (brief, section 5)

Every `MC_*` configuration has all of these but the last two of `MC.tla`: `NothingKept` is in those
of CH-8 and in the walks that have its suggested fix, `NeverDone` in `MC_premise_done`. Every
`clock_*` one has all five of its own. The `MC_live_*` ones leave `NoLostWakeup` out, so that its
temporal form is what they check.

| Invariant | Defined in | Targets | Can fail: the planted defect that violates it |
|---|---|---|---|
| TypeOK | `base.tla`, `clock.tla` | the model itself | `uncount_twice`: an entry given up is counted out twice; on a clock `no_cap`: a due time past the range is not made `NEVER` |
| TakenOnce | `base.tla` | Scenario 4 | `head_store`: the head is stored, not compared and exchanged |
| FifoPerSender | `base.tla` | Scenario 4 | `link_front`: a node is linked before the others |
| NoLoss | `base.tla` | Scenario 4 | `link_store`: the link is a plain store |
| TailAhead (added) | `base.tla` | Scenario 4: the tail is never behind the head | `pass_tail`: a receiver takes without helping the tail |
| RetiredOnce | `base.tla` | Scenarios 1, 4 | `retire_new`: the node taken is retired, not the one before it |
| Capacity | `base.tla` | Scenarios 3, 4 | `cap_off`: one value more than the capacity |
| NoneIsSound | `base.tla` | Scenario 4 | `no_last_look`: no last look after the end was seen |
| CountCovers | `base.tla` | Scenario 1 | `count_late`: the count is raised after the entry is in |
| OneEntry | `base.tla` | Scenarios 1, 5 | `keep_entry`: a wait given up leaves its entry |
| CellExclusive | `base.tla` | Scenario 1 | `cell_open`: a waker is taken whatever the cell's state |
| AckedOnlyIfTaken | `base.tla` | Scenario 2 | `ack_early`: the count of values taken is raised before the take |
| SelectTakesOne | `base.tla` | Scenario 5 | `select_two`: a second arm is taken too |
| OneChunkEnough (added) | `base.tla` | the bound: no list needs a second chunk where the case gives it one | `MC_premise_one_chunk`: one slot a chunk and two receivers that wait |
| NoLostWakeup | `MC.tla`, `clock.tla` | Scenarios 1, 2, 3, 5, 6 | `no_recheck`, `notify_first`, `no_pass_on`, `takeover_live`, `disc_one`, `waker_drop`, `select_keeps_wakeup`; on a clock `deaf_deadline`; and CH-1 to CH-4, CH-11 |
| NothingKept (added) | `MC.tla` | Scenario 4 | CH-8 |
| ClockOnce | `clock.tla` | Scenario 6 | `due_store`: the due word is stored, not exchanged |
| NeverEarly | `clock.tla` | Scenario 6 | `early`: a message is taken before it is due |
| EndIsSound (added) | `clock.tla` | Scenario 6 | `no_last_take`: the end is answered with no last take |
| NeverDone | `MC.tla`, `clock.tla` | the premise: a run of a case gets to its end, so the invariants at rest are not vacuous | `MC_premise_done` and `clock_premise_done` have to violate it |

**Liveness.** No lost wakeup is checked in two forms. `NoLostWakeup` is a safety invariant about
states at rest: when every party has ended or waits, and no step but a new operation is left,
no waiting party has its condition true. It implies the liveness wanted (every operation that can
complete does) for programs that end, because each step of the model lowers what is left to do or
repeats a loop that another party's step made it repeat. `AllDone` is that liveness as a temporal
property under weak fairness of each party (`LiveSpec`), checked on five small cases, and its two
planted defects show that it can fail. No lock-freedom claim is made or checked: a loop that
another party keeps defeating is fair behaviour here.

`Trace.cfg` and `ClockTrace.cfg` enable the safety invariants on every state of a validated
trace, except `NoLostWakeup` and `NothingKept`, which speak of a run at rest: some traces record a
defect on purpose, and end there.

## Model-checkable questions (brief, section 6.1)

| Question | Answer | Configuration |
|---|---|---|
| MC-1: an async send waits with room | yes (CH-1) | `MC_hunt_send_async_room` |
| MC-2: a rendezvous send waits after its value was taken | yes (CH-2) | `MC_hunt_rendezvous_ack`, `MC_hunt_rendezvous_async`, `MC_hunt_rendezvous_turns` |
| MC-3: an async operation polled with a new waker waits for good | yes (CH-3) | `MC_hunt_new_waker` |
| MC-4: a task awaiting a clock is left asleep past the due time | yes (CH-4) | `clock_hunt_new_waker` |
| MC-5: the scan of `notify_one` passes over a waiter that needed the wakeup | on the lists of the receivers and of the senders that wait for room: no, within the bounds. On `acks`: yes, the second way into CH-2 | `MC_recv`, `MC_recv_three`, `MC_until`, `MC_full`, `MC_chunks`; `MC_hunt_rendezvous_swap` |
| MC-6: the waker cell loses a wake or has two writers | no, within the bounds | `MC_task`, `MC_task_again`, `MC_full_task_again` |
| MC-7: a value is lost, taken twice or out of order | no, within the bounds | `MC_queue`, `MC_disc`, `MC_gone`, `MC_full*` |
| MC-8: a `select!` leaves a wakeup unused or an entry behind | no, within the bounds | `MC_select*` |
| MC-9: a bounded channel keeps values nobody can take | yes (CH-8) | `MC_hunt_kept_values` |
| MC-10: a receive of a clock waits for good after its message was taken | yes (CH-11) | `clock_hunt_taken_recv`, `clock_hunt_taken_async`, `clock_hunt_taken_select` |

## The reduction

Two devices keep the searches small; neither hides a behaviour that an invariant can see.

- **Local steps first** (`Alone` in `MC.tla`): when a party's next step touches nothing another
  party can see or change, or has one outcome whatever the others do before it, only that step
  is taken. These steps are the labels of `LocalLabels`; the start and the return of an
  operation; the look at a deadline (which may have passed at any time); the load of a flag
  (`gone`, `disc`) that is already set, or that no program of the case sets (`FlagStays`); and
  the settled steps (`Settled`), for example an exchange that has lost already, or the load of a
  link that is there. With a planted defect, which may break what `Settled` rests on, no step
  counts as settled.
- **A view** (`View` in `MC.tla`): tickets are compared by their order only; a signal is known by
  where it is referred to, not by its number; signals and nodes behind the head that no party
  holds are dropped, and so is which node a loaded tail is when it is not the loaded head; and of
  the states that differ only in the names of parties with the same program, one stands for all.
  So the counts of distinct states in `RESULTS.txt` are counts of views.

`reduction.sh` checks both: it searches a case with the two devices, and again with neither
(every step where it falls, every state as it is), and compares the views of the states in
which no step is left that the first device takes early. The two searches have to reach the same
ones. `REDUCTION.txt` has the result for each case. (The other states, those on the way through
steps taken early, depend on which of two twins a run meets first: where parties have the same
program, the count of distinct states can differ by a few from one run to the next.) The
temporal configurations use neither device, and a trace is validated with the labels of
`LocalLabels` taken first and nothing else.

## Changes from the brief, made while writing the spec

- Two forms of the model for a suggested fix: `Fix` switches it on, so that each `MC_hunt_*` has a
  `MC_fix_*` twin that has to be clean.
- The two arms of a `select!` over one channel (`MC_select_same`) came from the harness's
  scenario of that name.
- One change that looks like a fix of CH-2 and is none (`ack_swap`) is in the model, with the
  configuration that shows it.
- `is_disconnected` of a clock is up to three steps (two loads of the due word and a reading of
  the clock), not one: CH-11 for `recv_async` and `select!` is only visible at that grain.

## Not covered

- Memory orderings: the model is sequentially consistent. The two fences of the wakeup protocol
  are not steps of it, so nothing here says they are needed or enough.
- kovan's reclamation: a node is retired once and by one party (`RetiredOnce`), and what a guard
  protects is taken from kovan's documentation.
- More than two chunks, more than four parties in a complete search (the walks have five and
  six), more than two channels in a `select!`, a capacity above three.
- The counters at their ends, panics, the expansion of `select!`, wasm32, the `recycle` feature.
